package mcpsdk

import "github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"

// Outcome is the single answer of an Invoke: exactly one of a full CallToolResult, a native McpRpcError and a local
// refusal. The zero Outcome is invalid and is reported to the caller as ReasonInvalidOutcome. Its contract and the
// wire form belong to package responder, which sends it.
type Outcome = responder.Outcome

// Reason names why a call was refused locally, by the platform or by the Implementation, instead of being
// answered by the tool. It is the machine-readable part of a local refusal.
type Reason = responder.Reason

// Reasons of refusals the SDK itself produces; the codes and the cases are those of package responder and the
// README table "Local refusals produced by the SDK". Before the effect means the Implementation was not called.
const (
	ReasonExpired                = responder.ReasonExpired
	ReasonNotServed              = responder.ReasonNotServed
	ReasonBindingUnverifiable    = responder.ReasonBindingUnverifiable
	ReasonInvalidSpec            = responder.ReasonInvalidSpec
	ReasonInvalidRequest         = responder.ReasonInvalidRequest
	ReasonToolNotAllowed         = responder.ReasonToolNotAllowed
	ReasonToolNotFound           = responder.ReasonToolNotFound
	ReasonCredentialsRefused     = responder.ReasonCredentialsRefused
	ReasonCredentialsUnavailable = responder.ReasonCredentialsUnavailable
	ReasonCatalogueUnavailable   = responder.ReasonCatalogueUnavailable
	ReasonHandlerFailed          = responder.ReasonHandlerFailed
	ReasonHandlerTimeout         = responder.ReasonHandlerTimeout
	ReasonInvalidOutcome         = responder.ReasonInvalidOutcome
	ReasonRedelivered            = responder.ReasonRedelivered
)

// ImplementationRefusalCode is the McpRpcError code of a refusal returned through LocalRefusal.
const ImplementationRefusalCode = responder.ImplementationRefusalCode

// Result is a complete MCP CallToolResult as a JSON object text (content, structuredContent, isError, _meta and
// extensions), without the outer JSON-RPC wrapper. The text is sent exactly as given. A result whose isError is
// true is still a Result: it is a tool outcome, not an RPC error and not a refusal.
func Result(callToolResult []byte) Outcome { return responder.Result(callToolResult) }

// RPCError is a native MCP/JSON-RPC error of the call, for example one received from an upstream MCP server. code is
// sent even when it is 0; data is the JSON text of error.data, where nil means the member is absent and the text
// "null" means an explicit JSON null.
func RPCError(code int64, message string, data []byte) Outcome {
	return responder.RPCError(code, message, data)
}

// LocalRefusal is a refusal made by the Implementation itself (for example a rejected request it cannot serve). It is
// sent as an McpRpcError with ImplementationRefusalCode and data {"source":"egregon-local","reason":<reason>}, so the
// caller can tell it from a native error of the tool.
func LocalRefusal(reason, message string) Outcome { return responder.LocalRefusal(reason, message) }
