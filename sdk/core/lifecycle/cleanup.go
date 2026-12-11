package lifecycle

// The canonical cleanup finalizers of the Egregon kinds. Each is owned by the controller of its kind, which puts it on
// an object before it makes any effect and takes it off when the cleanup is finished, and each is defined here once,
// so that a constructor of a child object, which carries it from the CREATE, and the controller name the same key.
const (
	RunCleanupFinalizer   = "egregon.ai/resources-finalizer"
	AgentCleanupFinalizer = "agent-controller.egregon.ai/finalizer"
	// AgentTranscriptArchiveFinalizer is on an Agent or ClusterAgent from its CREATE until the transcript archive of its
	// lifetime is settled: it is the hold of the archive controller co-hosted in the Agent controller, which owns it and
	// removes it before the AgentCleanupFinalizer, which is always the last key of the Agent.
	AgentTranscriptArchiveFinalizer = "agent-controller.egregon.ai/transcript-archive"
	SandboxCleanupFinalizer         = "egregon.ai/sandbox-cleanup"
	McpControllerCleanupFinalizer   = "egregon.ai/mcp-hosting-cleanup"
	QueueCleanupFinalizer           = "queues.egregon.ai/cleanup"
	ViewCleanupFinalizer            = "views.egregon.ai/cleanup"
	ProtocolAdapterCleanupFinalizer = "egregon.ai/protocol-adapter"
	BucketCleanupFinalizer          = "egregon.ai/bucket-controller"
	ProviderAuthCleanupFinalizer    = "egregon.ai/provider-auth"
	CloudAuthCleanupFinalizer       = "egregon.ai/cloud-auth"
	MemoryBankCleanupFinalizer      = "memory-controller.egregon.ai/finalizer"
	MemoryPolicyCleanupFinalizer    = "memory-controller.egregon.ai/policy-queues"
)

// cleanupFinalizers is the cleanup finalizer of each Egregon kind whose controller puts one. A kind that is not here
// (Mcp, ClusterMcp, AgentsGroup, Route, a native kind) has none to put in a CREATE.
var cleanupFinalizers = map[string]string{
	"TemplateRun":         RunCleanupFinalizer,
	"ClusterTemplateRun":  RunCleanupFinalizer,
	"Agent":               AgentCleanupFinalizer,
	"ClusterAgent":        AgentCleanupFinalizer,
	"Sandbox":             SandboxCleanupFinalizer,
	"McpController":       McpControllerCleanupFinalizer,
	"Queue":               QueueCleanupFinalizer,
	"ClusterQueue":        QueueCleanupFinalizer,
	"View":                ViewCleanupFinalizer,
	"ClusterView":         ViewCleanupFinalizer,
	"ProtocolAdapter":     ProtocolAdapterCleanupFinalizer,
	"Bucket":              BucketCleanupFinalizer,
	"ClusterBucket":       BucketCleanupFinalizer,
	"ProviderAuth":        ProviderAuthCleanupFinalizer,
	"ClusterProviderAuth": ProviderAuthCleanupFinalizer,
	"AWSAuth":             CloudAuthCleanupFinalizer,
	"AzureAuth":           CloudAuthCleanupFinalizer,
	"GCPAuth":             CloudAuthCleanupFinalizer,
	"JWTAuth":             CloudAuthCleanupFinalizer,
	"ClusterAWSAuth":      CloudAuthCleanupFinalizer,
	"ClusterAzureAuth":    CloudAuthCleanupFinalizer,
	"ClusterGCPAuth":      CloudAuthCleanupFinalizer,
	"ClusterJWTAuth":      CloudAuthCleanupFinalizer,
	"MemoryBank":          MemoryBankCleanupFinalizer,
	"MemoryPolicy":        MemoryPolicyCleanupFinalizer,
}

// archiveFinalizers is the transcript archive finalizer of each kind whose deletion is archived: the key that is put in the
// CREATE beside the cleanup finalizer.
var archiveFinalizers = map[string]string{
	"Agent":        AgentTranscriptArchiveFinalizer,
	"ClusterAgent": AgentTranscriptArchiveFinalizer,
}

func ArchiveFinalizer(kind string) (string, bool) {
	finalizer, ok := archiveFinalizers[kind]
	return finalizer, ok
}

func CleanupFinalizer(kind string) (string, bool) {
	finalizer, ok := cleanupFinalizers[kind]
	return finalizer, ok
}
