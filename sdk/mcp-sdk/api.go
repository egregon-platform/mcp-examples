package mcpsdk

import (
	"context"
	"encoding/json"

	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"
)

// Implementation is the tool logic of one MCP controller. One Implementation serves every Mcp bound to the
// controller; the addressed Mcp is passed to each call. Methods may be called concurrently, for different and for the
// same Mcp, within Policy.MaxConcurrentInvokes and Policy.MaxConcurrentInvokesPerMcp.
//
// Neither method has to know about NATS, JWTs, Kubernetes or the tool_call wire format. Neither is called for a
// command Core did not admit, and Invoke is not called for a command whose start deadline has passed or whose Mcp
// this controller lifetime no longer serves.
type Implementation interface {
	// Discover returns the native MCP tool declarations of the addressed Mcp for the selected credential context, each
	// as the JSON object of the MCP Tool (name, title, description, inputSchema, outputSchema, annotations, icons,
	// execution, _meta). The SDK keeps each declaration exactly as returned and publishes in Mcp.status.tools only its
	// short entry (core/toolhelp): purpose, compact input signature, annotation hints and delivery metadata. The
	// declaration itself is answered, whole, to the tool's help. Returning no error and no tools is a successful empty
	// catalogue; an error means the catalogue is unknown. Whitelist filtering is applied by the SDK: return every tool
	// the context offers. A declaration that uses the reserved top-level argument "help", or that a third-party source
	// declares unreadably, is published filtered with a reason and is not callable; the other tools are unaffected.
	Discover(ctx context.Context, req DiscoverRequest) ([]json.RawMessage, error)

	// Invoke runs one tool and returns its single Outcome. A non-nil error means the Implementation could not produce
	// an Outcome; the effect may or may not have happened, and the caller is told so (ReasonHandlerFailed). Invoke
	// is called at most once per delivered command in this process and is never retried by the SDK; see the ACK
	// contract in the README. ctx is cancelled on shutdown, when the Mcp stops being served and at
	// Policy.InvokeTimeout, and carries no credentials.
	Invoke(ctx context.Context, call Call) (Outcome, error)
}

// NativeTools is implemented by an Implementation whose tool declarations the platform itself authors (not a wrapper of a
// third-party MCP server). Summary is the authored short purpose of a tool, one complete sentence of what it does and
// why; it is what Mcp.status.tools publishes as the tool's description, and an empty one fails the catalogue. Without
// NativeTools every declaration is treated as third-party: its purpose is derived by core/toolhelp.ExternalSummary and a
// declaration that cannot be published is filtered alone.
type NativeTools interface {
	Summary(tool string) string
}

// McpSpec is the part of Mcp.spec an implementation may need. Fields that are absent in the Mcp are empty/nil here.
type McpSpec struct {
	// URL is spec.url, the configured HTTP endpoint. Empty for an implementation that does not use HTTP.
	URL string
	// ToolsWhitelist is spec.tools_whitelist as written; nil when omitted. The SDK enforces it; it is exposed for
	// implementations that want to avoid fetching what they will not offer.
	ToolsWhitelist []string
	// DefaultSecretName is spec.default_secret_name, a Secret of the Mcp's namespace.
	DefaultSecretName string
	// AllowSecretOverride is spec.allow_secret_override.
	AllowSecretOverride bool
}

// Mcp is the addressed Mcp object as the SDK observed it when the call or the discovery started.
type Mcp struct {
	Namespace  string
	Name       string
	UID        string
	Generation int64
	Spec       McpSpec
}

// SecretSnapshot is the content of one Secret as the SDK read it for a call. Data is the decoded Secret data.
type SecretSnapshot struct {
	Namespace       string
	Name            string
	UID             string
	ResourceVersion string
	Data            map[string][]byte
}

// Credentials is the credential context of a discovery or a call: which Secret, if any, the request is made with.
// It is selected and read by the SDK, so an Implementation that needs no credentials never touches Secrets and one
// that does gets the selected Secret only.
//
// There are exactly two contexts. The default one is the Mcp's default_secret_name; when the Mcp has none it is
// anonymous (no Secret). The override one is the Secret the caller named, allowed only by allow_secret_override.
// A failure to select or read the chosen Secret refuses the call; the SDK never falls back from an override to
// the default or from either to anonymous.
type Credentials struct {
	secret   *SecretSnapshot
	override bool
}

// NewCredentials builds the credential context of a call or a discovery for the tests of an Implementation, which
// cannot obtain one otherwise outside Run. A nil secret is the anonymous context; override marks a caller-selected
// Secret. The SDK never uses it: Run selects and reads the Secret itself. The snapshot is copied.
func NewCredentials(secret *SecretSnapshot, override bool) Credentials {
	if secret == nil {
		return Credentials{override: override}
	}
	snapshot := *secret
	snapshot.Data = make(map[string][]byte, len(secret.Data))
	for k, v := range secret.Data {
		snapshot.Data[k] = append([]byte(nil), v...)
	}
	return Credentials{secret: &snapshot, override: override}
}

// Anonymous reports that no Secret is selected: the Mcp has no default Secret and the caller selected none.
func (c Credentials) Anonymous() bool { return c.secret == nil }

// Override reports that the caller selected the Secret, replacing the Mcp default entirely.
func (c Credentials) Override() bool { return c.override }

// Secret returns the selected Secret. The data is a copy: the implementation may keep or modify it.
func (c Credentials) Secret() (SecretSnapshot, bool) {
	if c.secret == nil {
		return SecretSnapshot{}, false
	}
	out := *c.secret
	out.Data = make(map[string][]byte, len(c.secret.Data))
	for k, v := range c.secret.Data {
		out.Data[k] = append([]byte(nil), v...)
	}
	return out, true
}

// DiscoverRequest is one discovery: the addressed Mcp and the credential context to list tools in.
type DiscoverRequest struct {
	Mcp         Mcp
	Credentials Credentials
}

// Call is one admitted tool call. It exists only for a command Core admitted and that passed the SDK's checks
// immediately before the effect; there is no way to construct a Call from a refused or zero delivery.
type Call struct {
	// Mcp is the addressed Mcp.
	Mcp Mcp
	// Tool is the tool name (Envelope.verb); it is in the Mcp whitelist and in the catalogue of Credentials.
	Tool string
	// Arguments is the exact JSON object text the caller sent, or nil when the caller sent no arguments. Absent
	// arguments are not `{}`.
	Arguments json.RawMessage
	// Credentials is the context selected for this call, already validated.
	Credentials Credentials
	// CallID is the id of the command Envelope; it is stable across redeliveries and suits idempotency keys.
	CallID string
	// Attempt is the JetStream delivery count of the command, 1 for the first delivery. A value above 1 means an
	// earlier delivery was lost or not acknowledged and an effect may already have happened in another process.
	Attempt int

	// progress sends the PROGRESS replies of this delivery; the zero value for a Call that Run did not create.
	progress responder.Progress
}

// ProgressKind says what a PROGRESS reply of a call carries.
type ProgressKind = responder.ProgressKind

const (
	// ProgressNotification is an MCP notifications/progress (ToolProgress), sent by Call.Progress.
	ProgressNotification = responder.ProgressNotification
	// InitialAcceptance is an early CallToolResult that is not the outcome of the call (CallToolResponse), sent by
	// Call.Accept.
	InitialAcceptance = responder.InitialAcceptance
)

// ProgressReply is one PROGRESS reply of a call as the Implementation gave it: JSON is the params object of a
// notifications/progress for ProgressNotification and a CallToolResult for InitialAcceptance, unchanged.
type ProgressReply = responder.ProgressReply

// Progress sends one PROGRESS reply to the caller before the result of the call: paramsJSON is the params object of an
// MCP notifications/progress (progressToken, progress, optional total and message), as JSON text and sent as it is.
// The result of the call stays the single FINAL reply, which Invoke returns as its Outcome.
//
// A PROGRESS reply is informational and is published once, with no retry: a returned error means this notification was
// not (provably) delivered, and the handler decides whether that matters. An error is also returned for params that are
// not a JSON object, and once the call has been concluded (after Invoke returned or timed out). Progress may be called
// from several goroutines; replies are numbered in the order the calls reach the SDK.
func (c Call) Progress(ctx context.Context, paramsJSON json.RawMessage) error {
	return c.progress.Notify(ctx, paramsJSON)
}

// Accept publishes the initial acceptance of the call as a PROGRESS reply whose payload is a CallToolResponse carrying
// resultJSON, a complete MCP CallToolResult (for example content plus structuredContent {"accepted":true,
// "operation_id":"..."}), sent as it is and checked like the result of an Outcome. It is not the outcome of the call:
// the single FINAL reply stays the Outcome that Invoke returns, which may come much later while the SDK keeps the
// delivery alive. Call Accept as soon as the work is accepted and return the Outcome when it has finished.
//
// The caller has to put CallToolResponse into the PROGRESS types of its request (core.KnownRequest.ProgressTypeURLs);
// otherwise Core refuses the reply, and a request whose FINAL types contain CallToolResponse would be closed by it.
//
// Like Progress, Accept is published once with no retry: a returned error means this reply was not (provably)
// delivered, and it is also returned for a resultJSON that is not a CallToolResult object and once the call has been
// concluded (Core refuses a reply after the FINAL with reply_after_final). It may be called from several goroutines.
func (c Call) Accept(ctx context.Context, resultJSON json.RawMessage) error {
	return c.progress.Accept(ctx, resultJSON)
}

// WithProgressSink returns a copy of the call whose Progress and Accept hand their reply to send, for the tests of an
// Implementation, which have no other way to obtain a Call that can report progress outside Run. Run never uses it.
func (c Call) WithProgressSink(send func(ctx context.Context, reply ProgressReply) error) Call {
	c.progress = responder.NewProgress(send)
	return c
}
