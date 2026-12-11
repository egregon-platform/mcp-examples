package telemetry

// Record-level attributes set by the source. They live on the LogRecord / Span / Datapoint, never on the service
// Resource, because one service serves many namespaces. The per-instance SDK receiver accepts them; every other
// Collector receiver scrubs them before k8sattributes restores context from the actual Pod.
const (
	AttrCluster        = "egregon.cluster"
	AttrScopeRequested = "egregon.scope.requested"
	AttrNamespaceName  = "egregon.namespace.name"
	AttrNamespaceUID   = "egregon.namespace.uid" // only when the source truly knows it
	AttrKind           = "egregon.resource.kind"
	AttrName           = "egregon.resource.name"
	AttrUID            = "egregon.resource.uid"
	AttrCategory       = "egregon.category"
)

// Attributes stamped by the Collectors only. They are scrubbed from every input including the SDK receiver; a source
// must never set them.
const (
	AttrInstance         = "egregon.instance"
	AttrTenantUID        = "egregon.tenant.uid"
	AttrScopeKind        = "egregon.scope.kind"
	AttrVisibilityLevel  = "egregon.visibility.level"
	AttrVisibilityReason = "egregon.visibility.reason"
	AttrRetentionDays    = "egregon.retention.days"
	// AttrExportDestinationID is the id of the client OTLP export a delivery datapoint of the outbound Collector
	// belongs to (the suffix of its exporter component, Telemetry status.export_destination_id). Only the policy
	// Collector sets it, on the delivery metrics of that destination, and the client copy never carries it.
	AttrExportDestinationID = "egregon.export.destination.id"
)

// Intermediate claims of a hosted MCP process's `egregon.mcp.call` event: the namespace, Mcp name and Mcp UID the process says the call
// is for. They are set ONLY by the root router from the claim of an untrusted workload record, are Collector-only like the stamps (a source
// sets none; the instance SDK receiver scrubs them), are NOT verified identity, and are deleted by the instance policy Collector after the
// generated namespace-pair mapping has used them.
const (
	AttrMcpClaimNamespace = "egregon.mcp.claim.namespace"
	AttrMcpClaimName      = "egregon.mcp.claim.name"
	AttrMcpClaimUID       = "egregon.mcp.claim.uid"
)

const (
	ScopeNamespace = "namespace"
	ScopeWorkspace = "workspace"
)

const (
	ScopeKindNamespace = "namespace"
	ScopeKindWorkspace = "workspace"
	ScopeKindInternal  = "internal"
)

const (
	VisibilityTenant   = "tenant"
	VisibilityInternal = "internal"
)

const (
	CategoryLogs      = "logs"
	CategoryRequests  = "requests"
	CategoryTraces    = "traces"
	CategoryMetrics   = "metrics"
	CategoryAudit     = "audit"
	CategoryLifecycle = "lifecycle"
	CategoryModel     = "model"
	CategoryMCP       = "mcp"
	CategoryMemory    = "memory"
)

// Content fields. They are keys of the LogRecord Body map (so the redaction processor masks nested values) and the
// <field> of the per-field size attributes (ContentOriginalSizeAttr, ContentTruncatedAttr). The Telemetry
// spec.content keys that gate them are model_prompt, model_response, mcp_parameters and mcp_result.
const (
	ContentPrompt     = "prompt"
	ContentResponse   = "response"
	ContentParameters = "parameters"
	ContentResult     = "result"
)

// BodyRuntime is the Body key of the numeric runtime snapshot record (egregon.agent.runtime): counters, gauges and histogram
// buckets of a resource's process, carried as one JSON structure (JSONContent(BodyRuntime, raw)). It is metrics data governed
// by spec.capture.metrics. It is NOT a content field: none of the four spec.content switches gates it and the
// TelemetryController's content-gate table does not list it. Emit has no category gate, so the key only receives the same
// egregon.content.limit / original_size / truncated attributes as every Body field.
const BodyRuntime = "runtime"

const ContentLimitAttr = "egregon.content.limit"

func ContentOriginalSizeAttr(field string) string {
	return "egregon.content." + field + ".original_size"
}

func ContentTruncatedAttr(field string) string { return "egregon.content." + field + ".truncated" }

// Secret reference attributes of MCP events: the Secret the call actually used. Never values.
const (
	AttrSecretNamespace       = "egregon.secret.namespace"
	AttrSecretName            = "egregon.secret.name"
	AttrSecretUID             = "egregon.secret.uid"
	AttrSecretResourceVersion = "egregon.secret.resource_version"
	AttrSecretSelection       = "egregon.secret.selection"
)

const (
	SecretSelectionDefault  = "default"
	SecretSelectionOverride = "override"
)

const (
	AttrCommandID      = "egregon.command.id"
	AttrCommandKind    = "egregon.command.kind"
	AttrCommandVerb    = "egregon.command.verb"
	AttrCommandAttempt = "egregon.command.attempt"
	AttrCommandOutcome = "egregon.command.outcome"
	AttrReplyKind      = "egregon.reply.kind"
)

const (
	AttrToolName        = "egregon.tool.name"
	AttrCallOutcome     = "egregon.call.outcome"
	AttrCallDurationMs  = "egregon.call.duration_ms"
	AttrErrorReason     = "egregon.error.reason" // stable reason code, never a message with values
	AttrErrorCode       = "egregon.error.code"
	AttrCallerKind      = "egregon.caller.kind"
	AttrCallerNamespace = "egregon.caller.namespace"
	AttrCallerName      = "egregon.caller.name"
	AttrCallerUID       = "egregon.caller.uid"
)

const (
	CallSucceeded = "succeeded"
	CallToolError = "tool_error"
	CallRPCError  = "rpc_error"
	CallRefused   = "refused"
	CallUnknown   = "unknown"
)

const (
	EventCommandSend     = "egregon.command.send"
	EventCommandDelivery = "egregon.command.delivery"
	EventCommandReply    = "egregon.command.reply"
	EventMCPCall         = "egregon.mcp.call"
)

// MaxContentBytes is the per-field content limit: the UTF-8 bytes of a text field, the compact JSON encoding of a JSON field.
// A longer field is shortened and reported through the size attributes.
const MaxContentBytes = 1 << 20

// Pod annotation keys written by the owning operators on a live Pod and read by the Collector k8sattributes
// processor by Pod UID. The instance is not an annotation: Collectors derive it from the Pod's physical namespace.
const (
	AnnotationCluster      = "telemetry.egregon.ai/cluster"
	AnnotationScope        = "telemetry.egregon.ai/scope"
	AnnotationNamespace    = "telemetry.egregon.ai/namespace"
	AnnotationNamespaceUID = "telemetry.egregon.ai/namespace-uid"
	AnnotationResourceKind = "telemetry.egregon.ai/resource-kind"
	AnnotationResourceName = "telemetry.egregon.ai/resource-name"
	AnnotationResourceUID  = "telemetry.egregon.ai/resource-uid"
)

const AnnotationPrefix = "telemetry.egregon.ai/"
