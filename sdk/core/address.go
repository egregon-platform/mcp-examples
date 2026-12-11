package core

import (
	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
)

type Kind = addressing.Kind

const (
	KindAgent              = addressing.KindAgent
	KindSandbox            = addressing.KindSandbox
	KindMcp                = addressing.KindMcp
	KindMemoryBank         = addressing.KindMemoryBank
	KindTemplate           = addressing.KindTemplate
	KindAgentsGroup        = addressing.KindAgentsGroup
	KindClusterMcp         = addressing.KindClusterMcp
	KindBucket             = addressing.KindBucket
	KindClusterBucket      = addressing.KindClusterBucket
	KindClusterAgent       = addressing.KindClusterAgent
	KindClusterAgentsGroup = addressing.KindClusterAgentsGroup
	KindClusterTemplate    = addressing.KindClusterTemplate
	KindRoute              = addressing.KindRoute
	KindClusterRoute       = addressing.KindClusterRoute
	KindCron               = addressing.KindCron
	KindClusterCron        = addressing.KindClusterCron
	KindExternalSandbox    = addressing.KindExternalSandbox
	KindExternalClient     = addressing.KindExternalClient
)

func KindFromOneofName(name string) (Kind, bool) { return addressing.KindFromOneofName(name) }

type GroupResource = addressing.GroupResource

// ResourceScope is an immutable set of resources of one Kind that a consumer
// reads. It can only be built by the four constructors below; there is no way to
// supply a subject, a filter string or a platform scope. The zero value is invalid.
type ResourceScope struct {
	scope addressing.Scope
}

// ExactResource is one resource of one Workspace. Workspace and name must each
// contain a non-white-space rune, and kind must be one of the eighteen constants;
// a namespaced kind also needs a namespace with a non-white-space rune;
// otherwise ClassInvalid with Reason "invalid_scope". A cluster-scoped kind
// (KindClusterMcp, KindClusterBucket, KindClusterAgent,
// KindClusterAgentsGroup, KindClusterTemplate, KindClusterRoute, KindClusterCron) takes namespace "" and rejects any other value with Reason
// "unexpected_namespace". The values are used exactly as given.
func ExactResource(workspace string, kind Kind, namespace, name string) (ResourceScope, error) {
	s, err := addressing.ExactResource(workspace, kind, namespace, name)
	if err != nil {
		return ResourceScope{}, err
	}
	return ResourceScope{scope: s}, nil
}

func KindInNamespace(workspace string, kind Kind, namespace string) (ResourceScope, error) {
	s, err := addressing.KindInNamespace(workspace, kind, namespace)
	if err != nil {
		return ResourceScope{}, err
	}
	return ResourceScope{scope: s}, nil
}

func KindInWorkspace(workspace string, kind Kind) (ResourceScope, error) {
	s, err := addressing.KindInWorkspace(workspace, kind)
	if err != nil {
		return ResourceScope{}, err
	}
	return ResourceScope{scope: s}, nil
}

// KindAcrossTenants is every resource of kind in every tenant Workspace of the
// instance. Only the kind is validated; computing its filter does not call the
// WorkspaceResolver.
func KindAcrossTenants(kind Kind) (ResourceScope, error) {
	s, err := addressing.KindAcrossTenants(kind)
	if err != nil {
		return ResourceScope{}, err
	}
	return ResourceScope{scope: s}, nil
}

func (s ResourceScope) Kind() Kind { return s.scope.Kind() }

func (s ResourceScope) Workspace() (string, bool) { return s.scope.Workspace() }

// WorkspaceResolver returns the canonical tenant slug of a customer Workspace
// from trusted infrastructure or application state. Return ErrUnknownWorkspace
// when no binding exists; any other error means the source is unavailable.
type WorkspaceResolver = addressing.WorkspaceResolver

var ErrUnknownWorkspace = addressing.ErrUnknownWorkspace

// WorkspaceClusterCache is an optional capability of the WorkspaceResolver given to NewClient: the logical kcp cluster
// ID of a Workspace path, from state the process already holds (an informer index, the bootstrap document). It must do
// no I/O: Core calls it for the telemetry of every command (egregon.cluster, which the telemetry policy joins to a
// Tenant), and a lookup that reads kcp must not implement it. Without it, or when it does not know the path, the
// telemetry of that command states no cluster and the policy Collector drops it; the cluster is never guessed.
type WorkspaceClusterCache interface {
	CachedLogicalCluster(path string) (string, bool)
}

// RecipientLookup reports the current lifetime of a resource the serving process
// already knows. Return ErrUnknownRecipient when it is not served; any other
// error means the source is unavailable.
type RecipientLookup = addressing.RecipientLookup

type RecipientKey = addressing.RecipientKey

type RecipientLifetime = addressing.RecipientLifetime

var ErrUnknownRecipient = addressing.ErrUnknownRecipient

// Subjects is the connection-free subject formula for a process that already
// holds the canonical tenant slug and builds broker permissions (AuthServer's
// NATS Auth Callout). It is the formula that sending and consumers use, not a
// copy of it. See addressing.Subjects: the instance must be canonical, the
// stream name is not computed, and a cluster-scoped kind has the reserved
// namespace token ClusterNamespaceToken in the namespace position of its subject.
type Subjects = addressing.Subjects

func NewSubjects(instance string) (Subjects, error) { return addressing.NewSubjects(instance) }

// ClusterNamespaceToken is the namespace position of the subject and filters of
// a cluster-scoped kind; no namespace can encode to it.
const ClusterNamespaceToken = addressing.ClusterNamespaceToken
