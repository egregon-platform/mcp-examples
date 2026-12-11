package streamablehttp

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	mcpsdk "github.com/zefir01/ai-platform/services/egregon/mcp-sdk"
)

type RPCFailure struct {
	Code    int64
	Message string
	Data    json.RawMessage // nil: the member was absent; "null": an explicit null
}

func (e *RPCFailure) Error() string {
	return "the upstream answered with JSON-RPC error " + strconv.FormatInt(e.Code, 10)
}

// EffectFreeFailure is a failure that proves the upstream did not run the request: it was never fully sent, or the
// upstream rejected it at the HTTP level before executing it. A controller also uses it for its own refusals made
// before any request.
type EffectFreeFailure struct{ Reason, Message string }

func (e *EffectFreeFailure) Error() string { return e.Reason + ": " + e.Message }

const (
	ReasonUpstreamURLInvalid    = "upstream_url_invalid"
	ReasonUpstreamUnreachable   = "upstream_unreachable"
	ReasonUpstreamRejected      = "upstream_rejected"
	ReasonUpstreamSessionFailed = "upstream_session_failed"
)

func rejectedMessage(status int) string {
	return fmt.Sprintf("the upstream answered HTTP %d before executing the request (redirects are not followed)", status)
}

// ErrSessionGone: the upstream answered 404 to a request that carried a session id, which means it did not know the
// session and did not process the request. Pool.With repeats such a request once on a new session; when the error still
// reaches the caller it was reported twice in a row.
var ErrSessionGone = errors.New("the upstream no longer knows the MCP session")

// OutcomeOf is how the answer of the upstream, or its absence, becomes an Outcome of the controller:
//
//	CallToolResult (also isError: true)      Result, byte for byte
//	JSON-RPC error                           RPCError, data absent / null / value kept
//	proven not run (not sent, HTTP 3xx/4xx)  LocalRefusal
//	anything else after the request was sent a returned error: the SDK reports that the effect is unknown
func OutcomeOf(result json.RawMessage, err error) (mcpsdk.Outcome, error) {
	var native *RPCFailure
	var refusal *EffectFreeFailure
	switch {
	case err == nil:
		return mcpsdk.Result(result), nil
	case errors.As(err, &native):
		return mcpsdk.RPCError(native.Code, native.Message, native.Data), nil
	case errors.As(err, &refusal):
		return mcpsdk.LocalRefusal(refusal.Reason, refusal.Message), nil
	case errors.Is(err, ErrSessionGone):
		// Reported twice in a row: the upstream did not process either request.
		return mcpsdk.LocalRefusal(ReasonUpstreamSessionFailed, "the upstream does not keep its MCP session"), nil
	}
	return mcpsdk.Outcome{}, err
}
