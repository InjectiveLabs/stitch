package forwarder

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"

	"github.com/InjectiveLabs/stitch/internal/history"
	"github.com/InjectiveLabs/stitch/internal/types"
)

const maxQueryErrorBytes = 64 * 1024

var accountTypeLookupError = regexp.MustCompile(`^no concrete type registered for type URL /[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)* against interface \*types\.AccountI$`)

func isAccountQuery(path string) bool {
	const accounts = "/cosmos/auth/v1beta1/accounts"
	if path == accounts {
		return true
	}
	address, ok := strings.CutPrefix(path, accounts+"/")
	return ok && address != "" && !strings.Contains(address, "/")
}

type retainedResponse struct {
	status int
	header http.Header
	body   []byte
}

type replayBody struct {
	io.Reader
	io.Closer
}

type failedRead struct{ err error }

func (r failedRead) Read([]byte) (int, error) { return 0, r.err }

// inspectQueryError distinguishes retryable retention failures from account
// decoder errors that should be relayed without affecting the LCD circuit.
// It restores every byte and any read error for the normal relay.
func inspectQueryError(resp *http.Response, key types.RouteKey) (missingState *retainedResponse, accountDecodeError bool) {
	if !key.Idempotent || (key.Protocol != types.ProtoAPI && key.Protocol != types.ProtoRPC) {
		return nil, false
	}
	if key.Protocol == types.ProtoAPI && resp.StatusCode < 400 {
		return nil, false
	}
	historical := key.Class == types.ClassByHeight && key.HeightOrZero() > 0
	accountQuery := key.Protocol == types.ProtoAPI && resp.StatusCode == http.StatusInternalServerError && isAccountQuery(key.Method)
	if !historical && !accountQuery {
		return nil, false
	}
	original := resp.Body
	body, err := io.ReadAll(io.LimitReader(original, maxQueryErrorBytes+1))
	resp.Body = &replayBody{Reader: io.MultiReader(bytes.NewReader(body), original), Closer: original}
	if err != nil {
		resp.Body = &replayBody{Reader: io.MultiReader(bytes.NewReader(body), failedRead{err}), Closer: original}
	}
	if err != nil || len(body) > maxQueryErrorBytes {
		return nil, false
	}
	var envelope struct {
		Code    json.RawMessage `json:"code"`
		Message string          `json:"message"`
		Error   *struct {
			Message string `json:"message"`
			Data    string `json:"data"`
		} `json:"error"`
		Result struct {
			Response struct {
				Code json.RawMessage `json:"code"`
				Log  string          `json:"log"`
			} `json:"response"`
		} `json:"result"`
	}
	if json.Unmarshal(body, &envelope) != nil {
		return nil, false
	}
	// The gRPC gateway maps codes.Unknown (2) to HTTP 500 when the SDK
	// cannot unpack a stored account. Other pages can still be served.
	if accountQuery && string(envelope.Code) == "2" && accountTypeLookupError.MatchString(envelope.Message) {
		return nil, true
	}
	if !historical {
		return nil, false
	}
	missing := false
	if key.Protocol == types.ProtoAPI {
		missing = nonzeroCode(envelope.Code) && history.Unavailable(envelope.Message)
	} else if envelope.Error != nil {
		missing = history.Unavailable(envelope.Error.Message + " " + envelope.Error.Data)
	} else if key.Method == "abci_query" {
		missing = nonzeroCode(envelope.Result.Response.Code) && history.Unavailable(envelope.Result.Response.Log)
	}
	if !missing {
		return nil, false
	}
	return &retainedResponse{status: resp.StatusCode, header: resp.Header.Clone(), body: body}, false
}

func nonzeroCode(raw json.RawMessage) bool {
	return len(raw) > 0 && string(raw) != "0" && string(raw) != `"0"` && string(raw) != "null"
}
