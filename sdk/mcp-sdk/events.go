package mcpsdk

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/record"

	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/responder"
)

// Reasons of the native Events written next to the logical Mcp for each finished call. The history is best-effort:
// Events are written asynchronously, may be aggregated or dropped by client-go, and carry only the tool name, the
// call id and a reason code, never a token, a header, arguments or a result.
const (
	EventToolCallSucceeded      = "ToolCallSucceeded"
	EventToolCallErrorResult    = "ToolCallErrorResult"
	EventToolCallRPCError       = "ToolCallRPCError"
	EventToolCallRefused        = "ToolCallRefused"
	EventToolCallOutcomeUnknown = "ToolCallOutcomeUnknown"
)

type eventSink struct {
	broadcaster record.EventBroadcaster
	recorder    record.EventRecorder
}

func newEventSink(ctx context.Context, kube kubernetes.Interface, host string) *eventSink {
	broadcaster := record.NewBroadcaster(
		record.WithContext(ctx),
		// A busy tool must not lose its history to client-go's default spam filter (25 events, then 1 per 5 minutes).
		record.WithCorrelatorOptions(record.CorrelatorOptions{BurstSize: 1000, QPS: 20}),
	)
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: kube.CoreV1().Events("")})
	return &eventSink{
		broadcaster: broadcaster,
		recorder:    broadcaster.NewRecorder(runtime.NewScheme(), corev1.EventSource{Component: "egregon-mcp-controller", Host: host}),
	}
}

func (s *eventSink) shutdown() { s.broadcaster.Shutdown() }

func mcpReference(namespace, name, uid string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion(apiGroup + "/" + apiVersion)
	u.SetKind("Mcp")
	u.SetNamespace(namespace)
	u.SetName(name)
	u.SetUID(types.UID(uid))
	return u
}

func (a *assignment) recordCall(rec responder.CallRecord) {
	var reason, eventType string
	switch rec.Class {
	case responder.CallSucceeded:
		reason, eventType = EventToolCallSucceeded, corev1.EventTypeNormal
	case responder.CallToolError:
		reason, eventType = EventToolCallErrorResult, corev1.EventTypeWarning
	case responder.CallRPCError:
		reason, eventType = EventToolCallRPCError, corev1.EventTypeWarning
	case responder.CallRefused:
		reason, eventType = EventToolCallRefused, corev1.EventTypeWarning
	default:
		reason, eventType = EventToolCallOutcomeUnknown, corev1.EventTypeWarning
	}
	message := "tool=" + rec.Request.Verb() + " call=" + rec.Request.ID()
	if rec.Detail != "" {
		message += " reason=" + rec.Detail
	}
	a.m.events.recorder.Event(mcpReference(a.ns, a.name, a.uid), eventType, reason, message)
	a.emitRecorded(rec)
}
