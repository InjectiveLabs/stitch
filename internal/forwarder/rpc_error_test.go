package forwarder

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/InjectiveLabs/stitch/internal/backend"
	"github.com/InjectiveLabs/stitch/internal/circuit"
	"github.com/InjectiveLabs/stitch/internal/types"
)

const evmRevert = `{"jsonrpc":"2.0","id":7,"error":{"code":3,"message":"execution reverted","data":"0xabcd"}}`

func TestRPCRequestRejection(t *testing.T) {
	const invalidParams = `{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"Invalid params"}}`
	for _, tc := range []struct {
		name   string
		p      types.Protocol
		status int
		body   string
		want   bool
	}{
		{"Comet parse error without ID", types.ProtoRPC, 500, `{"jsonrpc":"2.0","error":{"code":-32700,"message":"Parse error. Invalid JSON"}}`, true},
		{"invalid request", types.ProtoRPC, 500, strings.Replace(invalidParams, "-32602", "-32600", 1), true},
		{"method not found", types.ProtoEthRPC, 500, strings.Replace(invalidParams, "-32602", "-32601", 1), true},
		{"invalid params", types.ProtoRPC, 500, invalidParams, true},
		{"revert", types.ProtoEthRPC, 500, evmRevert, true},
		{"Comet code three", types.ProtoRPC, 500, evmRevert, false},
		{"internal error", types.ProtoRPC, 500, strings.Replace(invalidParams, "-32602", "-32603", 1), false},
		{"server error", types.ProtoEthRPC, 500, strings.Replace(invalidParams, "-32602", "-32000", 1), false},
		{"wrong protocol", types.ProtoAPI, 500, invalidParams, false},
		{"unavailable", types.ProtoEthRPC, 503, evmRevert, false},
		{"HTTP success", types.ProtoEthRPC, 200, evmRevert, false},
		{"wrong version", types.ProtoRPC, 500, strings.Replace(invalidParams, "2.0", "1.0", 1), false},
		{"error and result", types.ProtoRPC, 500, strings.Replace(invalidParams, `"id":1`, `"id":1,"result":null`, 1), false},
		{"invalid ID", types.ProtoRPC, 500, strings.Replace(invalidParams, `"id":1`, `"id":{}`, 1), false},
		{"missing message", types.ProtoEthRPC, 500, `{"jsonrpc":"2.0","id":7,"error":{"code":3}}`, false},
		{"malformed body", types.ProtoEthRPC, 500, strings.TrimSuffix(evmRevert, "}"), false},
		{"oversized body", types.ProtoEthRPC, 500, evmRevert + strings.Repeat(" ", maxQueryErrorBytes), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRPCRequestRejection(tc.p, tc.status, []byte(tc.body)); got != tc.want {
				t.Fatalf("recognized=%t, want %t", got, tc.want)
			}
		})
	}
}

func TestForwardRPCRequestRejection(t *testing.T) {
	const invalidParams = `{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"Invalid params"}}`
	for _, tc := range []struct {
		protocol   types.Protocol
		method     string
		idempotent bool
		body       string
	}{
		{types.ProtoRPC, "block", true, invalidParams},
		{types.ProtoEthRPC, "eth_sendRawTransaction", false, evmRevert},
	} {
		t.Run(tc.method, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("X-Upstream", "original")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer upstream.Close()
			b := mkBackend("upstream", upstream.URL)
			b.Endpoints[tc.protocol] = upstream.URL
			cm := circuit.NewManager(circuit.Policy{MinRequests: 1, ErrorThreshold: 1, OpenDuration: time.Nanosecond})
			cm.Record(b.Name, tc.protocol, false)
			f := newForwarderWithCircuit(stubSelector{[]*backend.Backend{b}}, cm, 1)
			rec := httptest.NewRecorder()
			f.Forward(rec, httptest.NewRequest(http.MethodPost, "/", nil), types.RouteKey{
				Protocol: tc.protocol, Method: tc.method, Class: types.ClassLatest, Idempotent: tc.idempotent,
			})
			if rec.Code != 500 || rec.Body.String() != tc.body || rec.Header().Get("X-Upstream") != "original" {
				t.Fatalf("status=%d body=%s headers=%v", rec.Code, rec.Body, rec.Header())
			}
			if cm.State(b.Name, tc.protocol) != circuit.StateHalfOpen || !cm.Allow(b.Name, tc.protocol) {
				t.Fatal("request rejection should release the canary")
			}
		})
	}
}

// Requests for which one backend rejects the input can still succeed on a
// competing backend. If neither succeeds, retain the complete JSON-RPC error.
func TestRPCRequestRejectionFanout(t *testing.T) {
	for _, dispatch := range []string{"hedge", "broadcast"} {
		for _, status := range []int{http.StatusOK, http.StatusInternalServerError} {
			t.Run(fmt.Sprintf("%s/alternative-%d", dispatch, status), func(t *testing.T) {
				const protocol = types.ProtoEthRPC
				const success = `{"jsonrpc":"2.0","id":7,"result":"0x42"}`
				cm := circuit.NewManager(circuit.Policy{MinRequests: 1, ErrorThreshold: 1, OpenDuration: time.Nanosecond})
				cm.Record("rejects", protocol, false)
				rejects := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("X-Upstream", "rejects")
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = io.WriteString(w, evmRevert)
				}))
				defer rejects.Close()
				alternative := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					// Make the rejection arrive first and verify it resolves its canary.
					for cm.State("rejects", protocol) != circuit.StateHalfOpen || !cm.Allow("rejects", protocol) {
						select {
						case <-r.Context().Done():
							return
						case <-time.After(time.Millisecond):
						}
					}
					w.Header().Set("X-Upstream", "alternative")
					w.WriteHeader(status)
					if status == http.StatusOK {
						_, _ = io.WriteString(w, success)
					} else {
						_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":7,"error":{"code":-32603,"message":"Internal error"}}`)
					}
				}))
				defer alternative.Close()
				a, b := mkBackend("rejects", rejects.URL), mkBackend("alternative", alternative.URL)
				a.Endpoints[protocol], b.Endpoints[protocol] = rejects.URL, alternative.URL
				f := newForwarderWithCircuit(stubSelector{[]*backend.Backend{a, b}}, cm, 2)
				f.policy.HedgeAfter = time.Millisecond
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, "/", nil)
				if dispatch == "hedge" {
					f.Hedge(rec, req, types.RouteKey{Protocol: protocol, Method: "eth_call", Class: types.ClassLatest, Idempotent: true})
				} else {
					f.Broadcast(rec, req, types.RouteKey{Protocol: protocol, Method: "eth_sendRawTransaction", Class: types.ClassBroadcast})
				}
				wantCode, wantBody, wantSource := http.StatusOK, success, "alternative"
				wantAlternative := circuit.StateClosed
				if status == http.StatusInternalServerError {
					wantCode, wantBody, wantSource = http.StatusInternalServerError, evmRevert, "rejects"
					wantAlternative = circuit.StateOpen
				}
				if rec.Code != wantCode || rec.Body.String() != wantBody || rec.Header().Get("X-Upstream") != wantSource {
					t.Fatalf("status=%d body=%s upstream=%s", rec.Code, rec.Body, rec.Header().Get("X-Upstream"))
				}
				if cm.State(a.Name, protocol) != circuit.StateHalfOpen || !cm.Allow(a.Name, protocol) || cm.State(b.Name, protocol) != wantAlternative {
					t.Fatalf("rejection breaker=%s alternative breaker=%s", cm.State(a.Name, protocol), cm.State(b.Name, protocol))
				}
			})
		}
	}
}

func TestRPCRequestRejectionDrainedLoser(t *testing.T) {
	const p = types.ProtoEthRPC
	cm := circuit.NewManager(circuit.Policy{MinRequests: 1, ErrorThreshold: 1, OpenDuration: time.Nanosecond})
	cm.Record("loser", p, false)
	if !cm.Acquire("loser", p) {
		t.Fatal("expected half-open canary")
	}
	f := newForwarderWithCircuit(stubSelector{}, cm, 2)
	results := make(chan broadcastResult, 1)
	results <- broadcastResult{backend: "loser", resp: &http.Response{StatusCode: 500}, body: []byte(evmRevert), requestRejected: true}
	f.drainResults(results, 1, p)
	if cm.State("loser", p) != circuit.StateHalfOpen || !cm.Acquire("loser", p) {
		t.Fatal("expected a free canary slot after the request rejection")
	}
}
