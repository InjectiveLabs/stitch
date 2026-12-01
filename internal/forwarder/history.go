package forwarder

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"

	"github.com/InjectiveLabs/stitch/internal/history"
	"github.com/InjectiveLabs/stitch/internal/types"
)

const maxQueryErrorBytes = 64 * 1024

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

// inspectQueryError distinguishes retryable historical retention failures from
// application errors that should be relayed with a neutral circuit outcome.
func inspectQueryError(resp *http.Response, key types.RouteKey) (missingState *retainedResponse, neutral bool) {
	historical := key.Idempotent && key.Class == types.ClassByHeight && key.HeightOrZero() > 0
	lcdQuery := key.Protocol == types.ProtoAPI && key.Idempotent &&
		(len(neutralLCDCodes[resp.StatusCode]) > 0 || (historical && resp.StatusCode >= 400))
	historicalRPC := key.Protocol == types.ProtoRPC && historical
	rpcError := (key.Protocol == types.ProtoRPC || key.Protocol == types.ProtoEthRPC) && resp.StatusCode == http.StatusInternalServerError
	if !lcdQuery && !historicalRPC && !rpcError {
		return nil, false
	}
	body := peekQueryErrorBody(resp)
	if body == nil {
		return nil, false
	}
	var missing bool
	if lcdQuery {
		var envelope struct {
			Code    json.RawMessage `json:"code"`
			Message string          `json:"message"`
		}
		if json.Unmarshal(body, &envelope) != nil {
			return nil, false
		}
		missing = historical && nonzeroCode(envelope.Code) && history.Unavailable(envelope.Message)
		if !missing {
			return nil, neutralLCDStatus(resp.StatusCode, envelope.Code, envelope.Message)
		}
	} else if historicalRPC {
		missing = missingRPCState(key.Method, body)
	}
	if missing {
		return &retainedResponse{status: resp.StatusCode, header: resp.Header.Clone(), body: body}, false
	}
	return nil, rpcError && isRPCRequestRejection(key.Protocol, resp.StatusCode, body)
}

func missingRPCState(method string, body []byte) bool {
	var envelope struct {
		Error *struct {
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
		return false
	}
	if envelope.Error != nil {
		return history.Unavailable(envelope.Error.Message + " " + envelope.Error.Data)
	}
	return method == "abci_query" && nonzeroCode(envelope.Result.Response.Code) && history.Unavailable(envelope.Result.Response.Log)
}

// peekQueryErrorBody returns a complete bounded response for inspection. The
// subsequent relay sees the original bytes and any upstream read error.
func peekQueryErrorBody(resp *http.Response) []byte {
	original := resp.Body
	body, err := io.ReadAll(io.LimitReader(original, maxQueryErrorBytes+1))
	var rest io.Reader = original
	if err != nil {
		rest = failedRead{err}
	}
	resp.Body = &replayBody{Reader: io.MultiReader(bytes.NewReader(body), rest), Closer: original}
	if err != nil || len(body) > maxQueryErrorBytes {
		return nil
	}
	return body
}

// Match the gRPC-Gateway HTTP mapping for statuses the native Cosmos gRPC
// circuit treats as neutral. Unavailable and DeadlineExceeded are failures.
var neutralLCDCodes = map[int][]codes.Code{
	http.StatusBadRequest:          {codes.InvalidArgument, codes.FailedPrecondition, codes.OutOfRange},
	http.StatusUnauthorized:        {codes.Unauthenticated},
	http.StatusForbidden:           {codes.PermissionDenied},
	http.StatusNotFound:            {codes.NotFound},
	http.StatusRequestTimeout:      {codes.Canceled}, // gRPC-Gateway v1
	http.StatusConflict:            {codes.AlreadyExists, codes.Aborted},
	http.StatusTooManyRequests:     {codes.ResourceExhausted},
	499:                            {codes.Canceled}, // gRPC-Gateway v2
	http.StatusInternalServerError: {codes.Unknown, codes.Internal, codes.DataLoss},
	http.StatusNotImplemented:      {codes.Unimplemented},
}

func neutralLCDStatus(httpStatus int, rawCode json.RawMessage, message string) bool {
	value, err := strconv.ParseUint(string(rawCode), 10, 32)
	if err != nil || strings.TrimSpace(message) == "" {
		return false
	}
	return slices.Contains(neutralLCDCodes[httpStatus], codes.Code(value))
}

func nonzeroCode(raw json.RawMessage) bool {
	return len(raw) > 0 && string(raw) != "0" && string(raw) != `"0"` && string(raw) != "null"
}
