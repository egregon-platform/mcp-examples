package mcpsdk

import (
	"context"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zefir01/ai-platform/services/egregon/core/telemetry"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"
)

// toolCall is what the single owner of the tool-call event knows of one command: the verified request, the Mcp, the
// credential context that was selected (zero when the call was refused before the selection) and the arguments.
// Prepare creates it and the assignment keeps it until the responder's call record arrives (recordCall).
type toolCall struct {
	req responder.Request
	// cluster is the logical cluster of the Workspace of the process (the bootstrap document), the verified identity
	// the telemetry policy joins to a Tenant; Envelope.workspace is a path and says nothing to the policy.
	cluster       string
	obj           mcpObject
	credentials   Credentials
	arguments     []byte
	started       time.Time
	effectStarted atomic.Int64
	// emitted is set by the first event of the call: the call event is emitted once, by whoever learns the outcome
	// first (Prepare for a refusal, the effect when it returns, the call record for what only the responder knows).
	emitted atomic.Bool
}

func (c *toolCall) duration() time.Duration {
	if began := c.effectStarted.Load(); began != 0 {
		return time.Since(time.Unix(0, began))
	}
	return time.Since(c.started)
}

func (c *toolCall) emitOnce(ctx context.Context, o responder.CallOutcome) {
	if c.emitted.CompareAndSwap(false, true) {
		c.emit(ctx, o, true)
	}
}

// emit emits the one egregon.mcp.call event of a command (responder.EmitCall): parameters and result are content
// fields of the event Body (the Collector policy decides whether they are kept), the Secret is only referenced,
// never its values.
func (c *toolCall) emit(ctx context.Context, o responder.CallOutcome, content bool) {
	event := responder.CallEvent{
		Request: c.req,
		Source: telemetry.Source{
			Cluster: c.cluster, Scope: telemetry.ScopeNamespace, Namespace: c.obj.namespace,
			Kind: "Mcp", Name: c.obj.name, UID: c.obj.uid,
		},
		Arguments: c.arguments, Duration: c.duration(), Outcome: o, Content: content,
	}
	if secret := c.credentials.secret; secret != nil {
		selection := telemetry.SecretSelectionDefault
		if c.credentials.override {
			selection = telemetry.SecretSelectionOverride
		}
		event.Secret = &telemetry.SecretRef{
			Namespace: secret.Namespace, Name: secret.Name, UID: secret.UID, ResourceVersion: secret.ResourceVersion, Selection: selection,
		}
	}
	responder.EmitCall(ctx, event)
}

// emitRecorded is the call event for what only the responder knows, from its call record (after the acknowledgement):
// the handler timeout and a handler that failed, which no effect reported, and an answer whose storage is not
// confirmed (Detail reply_*), which is a second record of a call whose outcome was already emitted and carries no
// content. A call that was already emitted with its real outcome is not emitted again.
func (a *assignment) emitRecorded(rec responder.CallRecord) {
	value, ok := a.calls.LoadAndDelete(rec.Request.ID())
	call, _ := value.(*toolCall)
	if !ok || call == nil {
		return
	}
	outcome := responder.CallOutcome{Class: rec.Class, Reason: rec.Detail}
	if strings.HasPrefix(rec.Detail, "reply_") {
		call.emitted.Store(true)
		call.emit(a.ctx, outcome, false)
		return
	}
	call.emitOnce(a.ctx, outcome)
}
