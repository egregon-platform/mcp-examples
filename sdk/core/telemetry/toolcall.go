package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
)

func CallerAttributes(sender *messagingv1alpha1.Address) []attribute.KeyValue {
	id, err := addressing.IdentityOf(sender)
	if err != nil {
		return nil
	}
	out := []attribute.KeyValue{attribute.String(AttrCallerKind, id.Kind.OneofName())}
	for _, f := range [...]struct{ attr, value string }{
		{AttrCallerNamespace, id.Namespace}, {AttrCallerName, id.Name}, {AttrCallerUID, id.UID},
	} {
		if f.value != "" {
			out = append(out, attribute.String(f.attr, f.value))
		}
	}
	return out
}

type ToolCall struct {
	Tool      string
	CommandID string
	Attempt   int
	Sender    *messagingv1alpha1.Address
	Source    Source
	// Secret is the Secret the call actually used, when the service selected one; never its values.
	Secret    *SecretRef
	Arguments []byte
	Duration  time.Duration
	// Outcome is CallSucceeded, CallToolError, CallRPCError, CallRefused or CallUnknown; Reason is the stable reason of a
	// refusal or of an unknown outcome and Code the code of an RPC error.
	Outcome string
	Reason  string
	Code    int64
	Message string // the error text of the call: content of the result field, never an attribute
	Result  []byte
	Content bool
}

func EmitToolCall(ctx context.Context, c ToolCall) {
	attrs := []attribute.KeyValue{
		attribute.String(AttrToolName, c.Tool),
		attribute.String(AttrCommandID, c.CommandID),
		attribute.Int(AttrCommandAttempt, c.Attempt),
		attribute.Int64(AttrCallDurationMs, c.Duration.Milliseconds()),
		attribute.String(AttrCallOutcome, c.Outcome),
	}
	severity := log.SeverityWarn
	switch c.Outcome {
	case CallSucceeded:
		severity = log.SeverityInfo
	case CallRPCError:
		attrs = append(attrs, attribute.Int64(AttrErrorCode, c.Code))
	case CallRefused:
		attrs = append(attrs, attribute.String(AttrErrorReason, c.Reason))
	case CallUnknown:
		attrs = append(attrs, attribute.String(AttrErrorReason, c.Reason))
		severity = log.SeverityError
	}
	attrs = append(attrs, CallerAttributes(c.Sender)...)
	if c.Secret != nil {
		attrs = append(attrs, c.Secret.Attributes()...)
	}
	var fields []Content
	if c.Content {
		if len(c.Arguments) > 0 {
			fields = append(fields, JSONContent(ContentParameters, c.Arguments))
		}
		if len(c.Result) > 0 {
			fields = append(fields, JSONContent(ContentResult, c.Result))
		} else if c.Message != "" {
			fields = append(fields, TextContent(ContentResult, c.Message))
		}
	}
	Emit(ctx, Event{Name: EventMCPCall, Category: CategoryMCP, Source: c.Source, Severity: severity, Attributes: attrs, Content: fields})
}
