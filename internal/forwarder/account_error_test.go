package forwarder

import (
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

func TestForwardAccountRegistryError(t *testing.T) {
	const paramsPath = "/cosmos/auth/v1beta1/params"
	for _, tc := range []struct {
		name     string
		path     string
		class    types.MethodClass
		halfOpen bool
	}{
		{"latest list", accountListPath + "?pagination.limit=1", types.ClassLatest, false},
		{"historical list", accountListPath + "?pagination.limit=1", types.ClassByHeight, false},
		{"historical account during recovery", accountListPath + "/inj1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqe2hm49", types.ClassByHeight, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == paramsPath {
					_, _ = io.WriteString(w, "healthy")
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Upstream", "original")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, accountRegistryError)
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
			if rec.Code != http.StatusInternalServerError || rec.Body.String() != accountRegistryError ||
				rec.Header().Get("Content-Type") != "application/json" || rec.Header().Get("X-Upstream") != "original" {
				t.Fatalf("changed upstream error: status=%d headers=%v body=%q", rec.Code, rec.Header(), rec.Body.String())
			}
			if got := cm.State(primary.Name, types.ProtoAPI); got != wantState {
				t.Fatalf("after account error: circuit=%s want %s", got, wantState)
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

func TestForwardOtherAccountErrorsStillCountAsFailures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		protocol types.Protocol
		method   string
		path     string
		status   int
		body     string
	}{
		{"other protocol", types.ProtoRPC, "GET", accountListPath, 500, accountRegistryError},
		{"other route", types.ProtoAPI, "GET", "/cosmos/bank/v1beta1/params", 500, accountRegistryError},
		{"write", types.ProtoAPI, "POST", accountListPath, 500, accountRegistryError},
		{"other status", types.ProtoAPI, "GET", accountListPath, 501, accountRegistryError},
		{"other code", types.ProtoAPI, "GET", accountListPath, 500, strings.Replace(accountRegistryError, `"code":2`, `"code":13`, 1)},
		{"other interface", types.ProtoAPI, "GET", accountListPath, 500, strings.Replace(accountRegistryError, "*types.AccountI", "*types.PubKey", 1)},
		{"extra error text", types.ProtoAPI, "GET", accountListPath, 500, strings.Replace(accountRegistryError, "*types.AccountI", "*types.AccountI: failed to read the database", 1)},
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
				t.Fatalf("status=%d body=%q circuit=%s", rec.Code, rec.Body.String(), cm.State(b.Name, tc.protocol))
			}
		})
	}
}
