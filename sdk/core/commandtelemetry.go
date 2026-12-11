package core

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/envelope"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/publish"
	"github.com/zefir01/ai-platform/services/egregon/core/telemetry"
)

// The canonical observations of a logical command. One command is one Envelope.id; every call that sends it is a
// separate send span with the same id (a retry by the caller is a new attempt; the repeats of the same bytes until the
// broker confirms them are inside the call, egregon.command.publish_attempts), every admission
// of a stored message is one delivery event carrying the broker's delivery count, every reply publish is one reply
// span. NATS publish, message and acknowledgement traffic is not observed as requests. Resource labels come from the
// source context the calling service put in ctx (telemetry.ContextWithSource).

func publishOutcome(o publish.Outcome) string {
	switch o {
	case publish.OutcomePublished:
		return "published"
	case publish.OutcomeUnknown:
		return "unknown"
	default:
		return "not_published"
	}
}

func recordFailure(span trace.Span, err error) {
	if err == nil {
		return
	}
	span.SetStatus(codes.Error, failureCode(err))
}

// failureCode is the stable stage/class/reason code of a core failure: never its message, which may name credentials'
// neighbours.
func failureCode(err error) string {
	if e, ok := err.(*failure.Error); ok {
		return string(e.Stage) + "/" + string(e.Class) + "/" + e.Reason
	}
	return "error"
}

// CommandSource is the source context of a command observed in Core: the addressed resource (kind, name, UID when the
// address has one, namespace when the kind is namespaced) in the logical cluster of the Workspace the Envelope names.
// What Core knows is the Workspace path, the cluster comes from the optional WorkspaceClusterCache (no I/O); without it the
// record states no cluster and the policy Collector drops it. A source the calling service put in ctx (telemetry.ContextWithSource) wins.
func (c *Client) CommandSource(ctx context.Context, workspace string, target *messagingv1alpha1.Address) telemetry.Source {
	if s := telemetry.SourceFrom(ctx); s.Cluster != "" {
		return s
	}
	id, err := addressing.IdentityOf(target)
	if err != nil {
		return telemetry.Source{}
	}
	src := telemetry.Source{Scope: telemetry.ScopeNamespace, Namespace: id.Namespace, Kind: id.Kind.String(), Name: id.Name, UID: id.UID}
	if id.Kind.ClusterScoped() {
		src.Scope = telemetry.ScopeWorkspace
	}
	if c.clusters != nil {
		if cluster, ok := c.clusters.CachedLogicalCluster(workspace); ok {
			src.Cluster = cluster
		}
	}
	return src
}

func commandAttributes(commandID string, env *messagingv1alpha1.Envelope) []attribute.KeyValue {
	return append([]attribute.KeyValue{
		attribute.String(telemetry.AttrCommandID, commandID),
		attribute.String(telemetry.AttrCommandVerb, env.GetVerb()),
	}, telemetry.CallerAttributes(env.GetSender())...)
}

func (c *Client) traceSend(ctx context.Context, packet CommandPacket, send func(context.Context) (PublishResult, error)) (PublishResult, error) {
	attrs := []attribute.KeyValue{attribute.String(telemetry.AttrCommandID, packet.MsgID)}
	source := telemetry.SourceFrom(ctx)
	if outer, err := envelope.OpenAuthEnvelope(packet.Data); err == nil {
		if in, err := envelope.Decode(outer.Value); err == nil {
			attrs = commandAttributes(packet.MsgID, in.Envelope)
			source = c.CommandSource(ctx, in.Envelope.GetWorkspace(), in.Envelope.GetRecipient())
		}
	}
	ctx, span := telemetry.StartSpan(ctx, telemetry.EventCommandSend, telemetry.CategoryRequests, source, attrs...)
	defer span.End()
	result, err := send(ctx)
	span.SetAttributes(attribute.String(telemetry.AttrCommandOutcome, publishOutcome(result.Outcome)), attribute.Bool("egregon.command.duplicate", result.Duplicate),
		attribute.Int("egregon.command.publish_attempts", result.Attempts))
	recordFailure(span, err)
	return result, err
}

func (c *Client) traceReply(ctx context.Context, in envelope.Inbound, send func(context.Context) (PublishResult, error)) (PublishResult, error) {
	attrs := append([]attribute.KeyValue{
		attribute.String(telemetry.AttrCommandID, in.Envelope.GetInReplyTo()),
		attribute.String("egregon.reply.id", in.Envelope.GetId()),
	}, telemetry.CallerAttributes(in.Envelope.GetRecipient())...)
	source := c.CommandSource(ctx, in.Envelope.GetWorkspace(), in.Envelope.GetSender())
	ctx, span := telemetry.StartSpan(ctx, telemetry.EventCommandReply, telemetry.CategoryRequests, source, attrs...)
	defer span.End()
	result, err := send(ctx)
	span.SetAttributes(attribute.String(telemetry.AttrCommandOutcome, publishOutcome(result.Outcome)), attribute.Bool("egregon.command.duplicate", result.Duplicate),
		attribute.Int("egregon.command.publish_attempts", result.Attempts))
	recordFailure(span, err)
	return result, err
}

func deliveryState(s DeliveryState) string {
	switch s {
	case DeliveryAdmitted:
		return "admitted"
	case DeliveryExpired:
		return "expired"
	case DeliveryRedeliveryLimit:
		return "redelivery_limit"
	case DeliveryRejected:
		return "rejected"
	default:
		return "unavailable"
	}
}

func (c *Client) emitDelivery(ctx context.Context, d CommandDelivery) {
	attrs := []attribute.KeyValue{attribute.String(telemetry.AttrCommandOutcome, deliveryState(d.state))}
	request := d.request
	if d.state == DeliveryAdmitted {
		request = d.command.request
	}
	source := telemetry.SourceFrom(ctx)
	if request.envelope != nil {
		attrs = append(attrs, commandAttributes(request.ID(), request.envelope)...)
		attrs = append(attrs, attribute.Int(telemetry.AttrCommandAttempt, int(request.Deliveries())))
		source = c.CommandSource(ctx, request.Workspace(), request.envelope.GetRecipient())
	}
	if d.refusal != nil {
		attrs = append(attrs, attribute.String("egregon.command.refusal", failureCode(d.refusal)))
	}
	telemetry.Emit(ctx, telemetry.Event{Name: telemetry.EventCommandDelivery, Category: telemetry.CategoryRequests, Source: source, Time: time.Now(), Attributes: attrs})
}
