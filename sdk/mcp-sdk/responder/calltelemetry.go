package responder

import (
	"context"
	"errors"
	"time"

	"github.com/zefir01/ai-platform/services/egregon/core/telemetry"
)

// CallOutcome is what the tool-call event says about the end of a call.
type CallOutcome struct {
	Class   CallClass
	Reason  string
	Code    int64
	Message string
	// Result is a CallToolResult text, when the effect returned one.
	Result []byte
}

// OutcomeOf describes an Outcome for the tool-call event.
func OutcomeOf(o Outcome) CallOutcome {
	class, reason, code, message := o.Telemetry()
	out := CallOutcome{Class: class, Reason: string(reason), Code: code, Message: message}
	out.Result, _ = o.ResultJSON()
	return out
}

// CallEvent is one tool call as the single egregon.mcp.call event describes it.
type CallEvent struct {
	Request Request
	// Source is the resource that serves the tool: its logical cluster, namespace and identity.
	Source telemetry.Source
	// Secret is the Secret the call actually used, when the service selected one; never its values.
	Secret    *telemetry.SecretRef
	Arguments []byte
	Duration  time.Duration
	Outcome   CallOutcome
	// Content says whether parameters and result are carried (as content fields, which the Collector policy gates).
	Content bool
}

// EmitCall emits the egregon.mcp.call event of a command (telemetry.EmitToolCall).
func EmitCall(ctx context.Context, e CallEvent) {
	req, o := e.Request, e.Outcome
	outcome := telemetry.CallUnknown
	switch o.Class {
	case CallSucceeded:
		outcome = telemetry.CallSucceeded
	case CallToolError:
		outcome = telemetry.CallToolError
	case CallRPCError:
		outcome = telemetry.CallRPCError
	case CallRefused:
		outcome = telemetry.CallRefused
	}
	telemetry.EmitToolCall(ctx, telemetry.ToolCall{
		Tool: req.Verb(), CommandID: req.CallID(), Attempt: req.Attempt(), Sender: req.Sender(),
		Source: e.Source, Secret: e.Secret, Arguments: e.Arguments, Duration: e.Duration,
		Outcome: outcome, Reason: o.Reason, Code: o.Code, Message: o.Message, Result: o.Result, Content: e.Content,
	})
}

// ObserveCalls is the one place where the platform services that answer through their own Handler (resourceserve)
// emit the tool-call event: it wraps the Handler so that a refusal before the effect and the Outcome of the effect each
// emit it once. The mcp-sdk assignment, which emits the event itself with the Secret it selected, is not wrapped.
// source gives the resource that serves the command.
func ObserveCalls(h Handler, source func(context.Context, Request) telemetry.Source) Handler {
	return observedHandler{inner: h, source: source}
}

type observedHandler struct {
	inner  Handler
	source func(context.Context, Request) telemetry.Source
}

func (h observedHandler) Prepare(ctx context.Context, req Request) Decision {
	started := time.Now()
	decision := h.inner.Prepare(ctx, req)
	emit := func(ctx context.Context, started time.Time, o CallOutcome) {
		event := CallEvent{Request: req, Source: h.source(ctx, req), Duration: time.Since(started), Outcome: o, Content: true}
		if tool, err := req.Decode(); err == nil {
			event.Arguments = []byte(tool.Arguments)
		}
		EmitCall(ctx, event)
	}
	switch decision.kind {
	case decisionRefuse:
		emit(ctx, started, OutcomeOf(decision.refusal))
	case decisionProceed:
		invoke := decision.invoke
		decision.invoke = func(ctx context.Context) (Outcome, error) {
			effectStarted := time.Now()
			outcome, err := invoke(ctx)
			switch {
			case err == nil:
				emit(ctx, effectStarted, OutcomeOf(outcome))
			case errors.Is(err, context.DeadlineExceeded):
				emit(ctx, effectStarted, CallOutcome{Class: CallUnknown, Reason: string(ReasonHandlerTimeout)})
			case ctx.Err() == nil:
				emit(ctx, effectStarted, CallOutcome{Class: CallUnknown, Reason: string(ReasonHandlerFailed)})
			}
			return outcome, err
		}
	}
	return decision
}
