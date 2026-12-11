package addressing

import "github.com/zefir01/ai-platform/services/egregon/core/internal/failure"

type ScopeShape uint8

const (
	ScopeExact ScopeShape = iota + 1
	ScopeKindInNamespace
	ScopeKindInWorkspace
	ScopeKindAcrossTenants
)

const (
	ReasonInvalidScope      = "invalid_scope"
	ReasonOutOfScope        = "out_of_scope"
	ReasonClusterScopedKind = "cluster_scoped_kind"
)

type Scope struct {
	shape     ScopeShape
	workspace string
	kind      Kind
	namespace string
	name      string
}

func invalidScope() error {
	return failure.New(failure.StageAddress, failure.ClassInvalid, ReasonInvalidScope)
}

// ExactResource is one resource of one Workspace. Constructors reject (ClassInvalid,
// ReasonInvalidScope) an invalid Kind or a blank (NonBlank) workspace or name, and a
// blank namespace of a namespaced Kind. A cluster-scoped Kind takes an empty
// namespace; a non-empty one is ReasonUnexpectedNamespace.
func ExactResource(workspace string, kind Kind, namespace, name string) (Scope, error) {
	if !kind.Valid() || !NonBlank(workspace) || !NonBlank(name) {
		return Scope{}, invalidScope()
	}
	if kind.ClusterScoped() {
		if namespace != "" {
			return Scope{}, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonUnexpectedNamespace)
		}
	} else if !NonBlank(namespace) {
		return Scope{}, invalidScope()
	}
	return Scope{shape: ScopeExact, workspace: workspace, kind: kind, namespace: namespace, name: name}, nil
}

func KindInNamespace(workspace string, kind Kind, namespace string) (Scope, error) {
	if !kind.Valid() || !NonBlank(workspace) || !NonBlank(namespace) {
		return Scope{}, invalidScope()
	}
	if kind.ClusterScoped() {
		return Scope{}, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonClusterScopedKind)
	}
	return Scope{shape: ScopeKindInNamespace, workspace: workspace, kind: kind, namespace: namespace}, nil
}

func KindInWorkspace(workspace string, kind Kind) (Scope, error) {
	if !kind.Valid() || !NonBlank(workspace) {
		return Scope{}, invalidScope()
	}
	return Scope{shape: ScopeKindInWorkspace, workspace: workspace, kind: kind}, nil
}

func KindAcrossTenants(kind Kind) (Scope, error) {
	if !kind.Valid() {
		return Scope{}, invalidScope()
	}
	return Scope{shape: ScopeKindAcrossTenants, kind: kind}, nil
}

func (s Scope) Kind() Kind { return s.kind }

func (s Scope) Workspace() (string, bool) {
	return s.workspace, s.shape != ScopeKindAcrossTenants && s.shape != 0
}

// CheckMember returns nil when the resource addressed in workspace belongs to
// the scope; otherwise a ClassRejected ReasonOutOfScope error. The zero Scope
// is ClassInvalid ReasonInvalidScope, never a member match. Comparison is
// literal; UID plays no part.
func (s Scope) CheckMember(workspace string, id Identity) error {
	out := failure.New(failure.StageAddress, failure.ClassRejected, ReasonOutOfScope)
	switch s.shape {
	case ScopeExact:
		if workspace == s.workspace && id.Kind == s.kind && id.Namespace == s.namespace && id.Name == s.name {
			return nil
		}
	case ScopeKindInNamespace:
		if workspace == s.workspace && id.Kind == s.kind && id.Namespace == s.namespace {
			return nil
		}
	case ScopeKindInWorkspace:
		if workspace == s.workspace && id.Kind == s.kind {
			return nil
		}
	case ScopeKindAcrossTenants:
		if id.Kind == s.kind {
			return nil
		}
	default:
		return invalidScope()
	}
	return out
}
