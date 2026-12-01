package forwarder

import (
	"encoding/json"
	"net/http"

	"github.com/InjectiveLabs/stitch/internal/types"
)

// Some endpoints return a JSON-RPC rejection with HTTP 500. Only the
// request-specific codes below provide no evidence about backend availability.
func isRPCRequestRejection(p types.Protocol, status int, body []byte) bool {
	if status != http.StatusInternalServerError || (p != types.ProtoRPC && p != types.ProtoEthRPC) || len(body) > maxQueryErrorBytes {
		return false
	}
	var reply struct {
		Version string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Result  json.RawMessage `json:"result"`
		Error   *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &reply) != nil || reply.Version != "2.0" || len(reply.Result) != 0 || reply.Error == nil || reply.Error.Message == "" {
		return false
	}
	// CometBFT omits the ID when it cannot decode the request. For other
	// replies the ID must be a JSON-RPC string, number, or null.
	if len(reply.ID) == 0 {
		return p == types.ProtoRPC && (reply.Error.Code == -32700 || reply.Error.Code == -32600)
	}
	switch reply.ID[0] {
	case '{', '[', 't', 'f':
		return false
	}
	switch reply.Error.Code {
	case -32700, -32600, -32601, -32602: // parse, invalid request, unknown method, invalid params
		return true
	case 3: // EVM execution reverted
		return p == types.ProtoEthRPC
	default:
		return false
	}
}
