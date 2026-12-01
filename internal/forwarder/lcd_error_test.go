package forwarder

import (
	"context"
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

const (
	accountListPath      = "/cosmos/auth/v1beta1/accounts"
	accountRegistryError = `{"code":2,"message":"no concrete type registered for type URL /cosmos.vesting.v1beta1.DelayedVestingAccount against interface *types.AccountI","details":[]}`
)

func TestForwardLCDApplicationErrors(t *testing.T) {
	const paramsPath = "/cosmos/auth/v1beta1/params"
	for _, tc := range []struct {
		name     string
		path     string
		class    types.MethodClass
		status   int
		body     string
		halfOpen bool
	}{
		{"latest accounts", accountListPath + "?pagination.limit=1", types.ClassLatest, 500, accountRegistryError, false},
		{"historical accounts", accountListPath + "?pagination.limit=1", types.ClassByHeight, 500, accountRegistryError, false},
		{"historical account during recovery", accountListPath + "/inj1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqe2hm49", types.ClassByHeight, 500, accountRegistryError, true},
		{"exchange internal", "/injective/exchange/v2/derivative/markets", types.ClassByHeight, 500, `{"code":13,"message":"query execution failed"}`, true},
		{"bank unimplemented", "/cosmos/bank/v1beta1/supply", types.ClassLatest, 501, `{"code":12,"message":"method not implemented"}`, false},
		{"staking not found", "/cosmos/staking/v1beta1/validators/missing", types.ClassLatest, 404, `{"code":5,"message":"validator not found"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == paramsPath {
					_, _ = io.WriteString(w, "healthy")
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Upstream", "original")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer upstream.Close()
			fallback := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("unexpected retry on fallback backend")
			}))
			defer fallback.Close()

			primary, secondary := mkBackend("archive", upstream.URL), mkBackend("fallback", fallback.URL)
			primary.Endpoints[types.ProtoAPI], secondary.Endpoints[types.ProtoAPI] = upstream.URL, fallback.URL
			cm := circuit.NewManager(circuit.Policy{MinRequests: 1, ErrorThreshold: 1, OpenDuration: time.Nanosecond})
			wantState := circuit.StateClosed
			if tc.halfOpen {
				cm.Record(primary.Name, types.ProtoAPI, false)
				wantState = circuit.StateHalfOpen
			}
			f := newForwarderWithCircuit(stubSelector{[]*backend.Backend{primary, secondary}}, cm, 2)
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			key := types.RouteKey{Protocol: types.ProtoAPI, Method: req.URL.Path, Class: tc.class, Idempotent: true}
			if tc.class == types.ClassByHeight {
				height := int64(151148034)
				key.Height = &height
				req.Header.Set("x-cosmos-block-height", "151148034")
			}
			rec := httptest.NewRecorder()
			f.Forward(rec, req, key)
			if rec.Code != tc.status || rec.Body.String() != tc.body ||
				rec.Header().Get("Content-Type") != "application/json" || rec.Header().Get("X-Upstream") != "original" {
				t.Fatalf("changed upstream error: status=%d headers=%v body=%q", rec.Code, rec.Header(), rec.Body.String())
			}
			if got := cm.State(primary.Name, types.ProtoAPI); got != wantState {
				t.Fatalf("after application error: circuit=%s want %s", got, wantState)
			}

			rec = httptest.NewRecorder()
			f.Forward(rec, httptest.NewRequest(http.MethodGet, paramsPath, nil), types.RouteKey{
				Protocol: types.ProtoAPI, Method: paramsPath, Class: types.ClassLatest, Idempotent: true,
			})
			if rec.Code != http.StatusOK || rec.Body.String() != "healthy" || cm.State(primary.Name, types.ProtoAPI) != circuit.StateClosed {
				t.Fatalf("subsequent healthy query: status=%d body=%q circuit=%s", rec.Code, rec.Body.String(), cm.State(primary.Name, types.ProtoAPI))
			}
		})
	}
}

func TestForwardUnrecognizedLCDServerErrorsCountAsFailures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		protocol types.Protocol
		method   string
		path     string
		status   int
		body     string
	}{
		{"other protocol", types.ProtoRPC, "GET", accountListPath, 500, accountRegistryError},
		{"write", types.ProtoAPI, "POST", accountListPath, 500, accountRegistryError},
		{"mismatched HTTP status", types.ProtoAPI, "GET", accountListPath, 501, accountRegistryError},
		{"unknown code", types.ProtoAPI, "GET", accountListPath, 500, `{"code":17,"message":"backend failure"}`},
		{"quoted code", types.ProtoAPI, "GET", accountListPath, 500, `{"code":"2","message":"backend failure"}`},
		{"proxy error", types.ProtoAPI, "GET", accountListPath, 500, `{"error":"upstream failed"}`},
		{"missing message", types.ProtoAPI, "GET", accountListPath, 500, `{"code":2}`},
		{"oversize body", types.ProtoAPI, "GET", accountListPath, 500, accountRegistryError + strings.Repeat(" ", maxQueryErrorBytes)},
		{"malformed JSON", types.ProtoAPI, "GET", accountListPath, 500, strings.TrimSuffix(accountRegistryError, "}")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer upstream.Close()
			b := mkBackend("archive", upstream.URL)
			b.Endpoints[tc.protocol] = upstream.URL
			cm := circuit.NewManager(circuit.Policy{MinRequests: 1, ErrorThreshold: 1, OpenDuration: time.Minute})
			f := newForwarderWithCircuit(stubSelector{[]*backend.Backend{b}}, cm, 1)
			rec := httptest.NewRecorder()
			f.Forward(rec, httptest.NewRequest(tc.method, tc.path, nil), types.RouteKey{
				Protocol: tc.protocol, Method: tc.path, Class: types.ClassLatest, Idempotent: tc.method == http.MethodGet,
			})
			if rec.Code != tc.status || rec.Body.String() != tc.body || cm.State(b.Name, tc.protocol) != circuit.StateOpen {
				t.Fatalf("status=%d body preserved=%t circuit=%s", rec.Code, rec.Body.String() == tc.body, cm.State(b.Name, tc.protocol))
			}
		})
	}
}

func TestForwardLCDAvailabilityErrorsFailOver(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		stall  bool
	}{
		{"unavailable", 503, `{"code":14,"message":"service unavailable"}`, false},
		{"deadline", 504, `{"code":4,"message":"deadline exceeded"}`, false},
		{"stalled unavailable response", 503, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				if tc.stall {
					w.(http.Flusher).Flush()
					select {
					case <-r.Context().Done():
					case <-time.After(time.Second):
						t.Error("forwarder waited for the body of a retryable latest-height response")
					}
					return
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer first.Close()
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, "healthy")
			}))
			defer second.Close()
			primary, fallback := mkBackend("first", first.URL), mkBackend("second", second.URL)
			primary.Endpoints[types.ProtoAPI], fallback.Endpoints[types.ProtoAPI] = first.URL, second.URL
			cm := circuit.NewManager(circuit.Policy{MinRequests: 1, ErrorThreshold: 1, OpenDuration: time.Minute})
			f := newForwarderWithCircuit(stubSelector{[]*backend.Backend{primary, fallback}}, cm, 2)
			rec := httptest.NewRecorder()
			f.Forward(rec, httptest.NewRequest(http.MethodGet, accountListPath, nil), types.RouteKey{
				Protocol: types.ProtoAPI, Method: accountListPath, Class: types.ClassLatest, Idempotent: true,
			})
			if rec.Code != 200 || rec.Body.String() != "healthy" || cm.State(primary.Name, types.ProtoAPI) != circuit.StateOpen {
				t.Fatalf("status=%d body=%q circuit=%s", rec.Code, rec.Body.String(), cm.State(primary.Name, types.ProtoAPI))
			}
		})
	}
}

type lcdTestResponse struct{ body io.ReadCloser }

func (s lcdTestResponse) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: s.body}, nil
}

func TestHistoricalLCDBodyInspectionReleasesCanceledTrial(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader, writer := io.Pipe()
	go func() {
		// A synchronous pipe write completes when the forwarder reads the
		// first byte. Cancel while it is still inspecting the response.
		_, _ = writer.Write([]byte("{"))
		cancel()
		_ = writer.CloseWithError(context.Canceled)
	}()

	b := mkBackend("trial", "fixture://archive")
	b.Endpoints[types.ProtoAPI] = "fixture://archive"
	cm := circuit.NewManager(circuit.Policy{MinRequests: 1, ErrorThreshold: 1, OpenDuration: time.Nanosecond})
	cm.Record(b.Name, types.ProtoAPI, false)
	f := newForwarderWithCircuit(stubSelector{[]*backend.Backend{b}}, cm, 1)
	f.pool.Transport(b.Name).RegisterProtocol("fixture", lcdTestResponse{body: reader})
	req := httptest.NewRequest(http.MethodGet, accountListPath, nil).WithContext(ctx)
	height := int64(151148034)
	rec := httptest.NewRecorder()
	f.Forward(rec, req, types.RouteKey{
		Protocol: types.ProtoAPI, Method: accountListPath, Class: types.ClassByHeight, Height: &height, Idempotent: true,
	})
	if rec.Body.Len() != 0 || cm.State(b.Name, types.ProtoAPI) != circuit.StateHalfOpen || !cm.Allow(b.Name, types.ProtoAPI) {
		t.Fatalf("canceled inspection: body=%q circuit=%s", rec.Body.String(), cm.State(b.Name, types.ProtoAPI))
	}
}
