package responder

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/types/known/anypb"

	"github.com/zefir01/ai-platform/services/egregon/core"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/internal/abi"
)

// Reason names why a call was refused locally, by the platform or by the Implementation, instead of being
// answered by the tool. It is the machine-readable part of a local refusal.
type Reason string

// Reasons of refusals the responder side produces, whoever the service is. Before the effect means the handler's Invoke
// was not called.
const (
	// ReasonExpired (before the effect): the command is authentic but its start deadline had passed.
	ReasonExpired Reason = "expired"
	// ReasonNotServed (before the effect): the Mcp is no longer served by this controller lifetime.
	ReasonNotServed Reason = "not_served"
	// ReasonBindingUnverifiable (before the effect): whether the Mcp is still served could not be established.
	ReasonBindingUnverifiable Reason = "binding_unverifiable"
	// ReasonInvalidSpec (before the effect): the Mcp spec is not valid for this controller.
	ReasonInvalidSpec Reason = "invalid_spec"
	// ReasonInvalidRequest (before the effect): the payload or its credentials binding violate the tool_call contract.
	ReasonInvalidRequest Reason = "invalid_request"
	// ReasonToolNotAllowed (before the effect): the tool is excluded by the Mcp tools_whitelist.
	ReasonToolNotAllowed Reason = "tool_not_allowed"
	// ReasonToolNotFound (before the effect): the tool is not in the catalogue of the selected credential context.
	ReasonToolNotFound Reason = "tool_not_found"
	// ReasonCredentialsRefused (before the effect): a credential override was requested and is not allowed.
	ReasonCredentialsRefused Reason = "credentials_refused"
	// ReasonCredentialsUnavailable (before the effect): the selected Secret could not be read. There is no fallback
	// to the default or to anonymous credentials.
	ReasonCredentialsUnavailable Reason = "credentials_unavailable"
	// ReasonCatalogueUnavailable (before the effect): discovery for the selected credential context failed.
	ReasonCatalogueUnavailable Reason = "catalogue_unavailable"
	// ReasonHandlerFailed (after the effect may have started): Invoke returned an error or panicked.
	ReasonHandlerFailed Reason = "handler_failed"
	// ReasonHandlerTimeout (after the effect may have started): Invoke did not finish within Policy.InvokeTimeout.
	ReasonHandlerTimeout Reason = "handler_timeout"
	// ReasonInvalidOutcome (after the effect may have started): Invoke returned an Outcome that is not a valid
	// CallToolResult or McpRpcError.
	ReasonInvalidOutcome Reason = "handler_invalid_outcome"
	// ReasonRedelivered (after the effect may have started): a command this process already started was delivered again.
	ReasonRedelivered Reason = "outcome_unknown_redelivered"
)

// Codes of McpRpcError produced by the SDK for local refusals, in the JSON-RPC implementation-defined server error
// range. A local refusal is told apart from a native error of the tool by data.source == "egregon-local".
var refusalCodes = map[Reason]int64{
	ReasonExpired:                -32001,
	ReasonNotServed:              -32002,
	ReasonBindingUnverifiable:    -32003,
	ReasonInvalidSpec:            -32004,
	ReasonInvalidRequest:         -32005,
	ReasonToolNotAllowed:         -32006,
	ReasonToolNotFound:           -32007,
	ReasonCredentialsRefused:     -32008,
	ReasonCredentialsUnavailable: -32009,
	ReasonCatalogueUnavailable:   -32010,
	ReasonHandlerFailed:          -32011,
	ReasonHandlerTimeout:         -32012,
	ReasonInvalidOutcome:         -32013,
	ReasonRedelivered:            -32014,
}

// ImplementationRefusalCode is the McpRpcError code of a refusal returned through LocalRefusal.
const ImplementationRefusalCode int64 = -32020

type outcomeKind uint8

const (
	kindResult outcomeKind = iota + 1
	kindRPCError
	kindRefusal
	kindAnswer
)

// Outcome is the single answer of an Invoke: exactly one of a full CallToolResult, a native McpRpcError and a local
// refusal. The zero Outcome is invalid and is reported to the caller as ReasonInvalidOutcome.
type Outcome struct {
	kind    outcomeKind
	result  []byte
	code    int64
	message string
	data    []byte
	reason  Reason
	// effectUnknown marks a refusal produced after the effect may have started.
	effectUnknown bool
	// answer and answerClass are the FINAL payload of an Answer and the call class the service gave it.
	answer      *anypb.Any
	answerClass CallClass
}

// Result is a complete MCP CallToolResult as a JSON object text (content, structuredContent, isError, _meta and
// extensions), without the outer JSON-RPC wrapper. The text is sent exactly as given. A result whose isError is
// true is still a Result: it is a tool outcome, not an RPC error and not a refusal.
func Result(callToolResult []byte) Outcome { return Outcome{kind: kindResult, result: callToolResult} }

// RPCError is a native MCP/JSON-RPC error of the call, for example one received from an upstream MCP server. code is
// sent even when it is 0; data is the JSON text of error.data, where nil means the member is absent and the text
// "null" means an explicit JSON null.
func RPCError(code int64, message string, data []byte) Outcome {
	return Outcome{kind: kindRPCError, code: code, message: message, data: data}
}

// LocalRefusal is a refusal made by the Implementation itself (for example a rejected request it cannot serve). It is
// sent as an McpRpcError with ImplementationRefusalCode and data {"source":"egregon-local","reason":<reason>}, so the
// caller can tell it from a native error of the tool.
func LocalRefusal(reason, message string) Outcome {
	return Outcome{kind: kindRefusal, code: ImplementationRefusalCode, message: message, reason: Reason(reason)}
}

// Answer is the FINAL outcome of a service that speaks a Codec of its own: payload is already encoded in that contract
// and is sent unchanged, and class is what the call history records for it (CallSucceeded, CallRefused for a refusal
// that the service made, CallUnknown for an answer that says the effect's outcome is unknown). The Responder does not
// look inside the payload. Under the tool_call contract (no Codec) an Answer is refused as an invalid outcome.
func Answer(payload *anypb.Any, class CallClass) Outcome {
	return Outcome{kind: kindAnswer, answer: payload, answerClass: class, effectUnknown: class == CallUnknown}
}

// ResultJSON returns the CallToolResult text of a Result outcome, so that an Implementation can be tested without
// running the lifecycle. It reports false for every other kind of outcome.
func (o Outcome) ResultJSON() ([]byte, bool) {
	if o.kind != kindResult {
		return nil, false
	}
	return o.result, true
}

// Telemetry describes the outcome for the call history of the service without its payload: the class, the stable
// reason of a refusal, the RPC error code and the error message (a native tool error or a refusal text; the caller
// treats it as content). Only the Result bytes are returned through ResultJSON.
func (o Outcome) Telemetry() (class CallClass, reason Reason, code int64, message string) {
	return o.class(), o.reason, o.code, o.message
}

func refusal(reason Reason, message string, effectUnknown bool) Outcome {
	return Outcome{kind: kindRefusal, code: refusalCodes[reason], message: message, reason: reason, effectUnknown: effectUnknown}
}

func (o Outcome) payload(codec *Codec, request core.VerifiedRequest) (*anypb.Any, error) {
	switch o.kind {
	case kindAnswer:
		if codec == nil {
			return nil, errors.New("an Answer is a payload of a Codec's contract, and this Responder speaks tool_call")
		}
		if o.answer == nil {
			return nil, errors.New("the Answer has no payload")
		}
		return o.answer, nil
	case kindRefusal:
		if codec != nil {
			return codec.Refusal(request, Refusal{Reason: o.reason, Message: o.message, EffectUnknown: o.effectUnknown})
		}
		if o.code == 0 {
			return nil, fmt.Errorf("the refusal reason %q is not one of the Reason constants", o.reason)
		}
		data := fmt.Appendf(nil, `{"source":"egregon-local","reason":%q}`, string(o.reason))
		return abi.RPCErrorPayload(o.code, o.message, data)
	}
	if codec != nil {
		return nil, errors.New("a tool_call outcome (Result, RPCError) cannot be sent under another contract")
	}
	switch o.kind {
	case kindResult:
		if err := abi.ValidateResult(o.result); err != nil {
			return nil, fmt.Errorf("result is not a CallToolResult: %w", err)
		}
		return abi.ResultPayload(o.result)
	case kindRPCError:
		if o.data != nil {
			if err := abi.ValidateRPCData(o.data); err != nil {
				return nil, fmt.Errorf("RPC error data: %w", err)
			}
		}
		return abi.RPCErrorPayload(o.code, o.message, o.data)
	}
	return nil, errors.New("the outcome is empty")
}

// CallClass is the category of a finished call as the call history distinguishes it.
type CallClass uint8

const (
	// CallSucceeded: the handler returned a CallToolResult that is not an error.
	CallSucceeded CallClass = iota + 1
	// CallToolError: the handler returned a CallToolResult with isError set.
	CallToolError
	// CallRPCError: the handler returned a native McpRpcError.
	CallRPCError
	// CallRefused: a local refusal before the effect.
	CallRefused
	// CallUnknown: the effect may have happened and its outcome is not known, or the reply is not confirmed stored.
	CallUnknown
)

func (o Outcome) class() CallClass {
	switch o.kind {
	case kindAnswer:
		return o.answerClass
	case kindResult:
		if abi.IsErrorResult(o.result) {
			return CallToolError
		}
		return CallSucceeded
	case kindRPCError:
		return CallRPCError
	}
	if o.effectUnknown {
		return CallUnknown
	}
	return CallRefused
}

// CallRecord is what became of one call whose command was admitted, or whose reply was owed: the entry of the call
// history. It carries only the verified request, a class and a reason code, never an argument, a token or a result.
type CallRecord struct {
	Request core.VerifiedRequest
	Class   CallClass
	// Detail is the machine-readable reason: the Reason of a refusal, or why the reply is not confirmed stored
	// ("reply_publish_outcome_unknown", "reply_not_published"). Empty for a result or a native error.
	Detail string
	// ReplyDuplicate is true when the PubAck of the FINAL reply was a duplicate: the stream already held a FINAL under the
	// reply id of this request, so a reply of a previous delivery may be what is stored, not this one. Only a record
	// with Class CallSucceeded and ReplyDuplicate false proves that the stream holds this delivery's own reply.
	ReplyDuplicate bool
}

// recordCall hands the history entry of a call that was answered, or whose answer could not be delivered, to the
// Record hook. A reply that was not published for a command without effect is retried by redelivery and is not
// recorded yet.
func (r *Responder) recordCall(request core.VerifiedRequest, out Outcome, final finalResult) {
	if r.record == nil {
		return
	}
	class := out.class()
	detail := string(out.reason)
	switch final.publish {
	case core.OutcomeUnknown:
		class, detail = CallUnknown, "reply_publish_outcome_unknown"
	case core.OutcomeNotPublished:
		if !out.effectUnknown && class == CallRefused {
			return
		}
		class, detail = CallUnknown, "reply_not_published"
	}
	r.record(CallRecord{Request: request, Class: class, Detail: detail, ReplyDuplicate: final.duplicate})
}
