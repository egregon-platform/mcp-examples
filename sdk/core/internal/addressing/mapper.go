package addressing

import (
	"context"
	"errors"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
)

const (
	ReasonInvalidInstance      = "invalid_instance"
	ReasonInvalidResolver      = "invalid_workspace_resolver"
	ReasonEmptyWorkspace       = "empty_workspace"
	ReasonUnknownWorkspace     = "unknown_workspace"
	ReasonWorkspaceUnavailable = "workspace_unavailable"
	ReasonEmptyTenantSlug      = "empty_tenant_slug"
	ReasonSubjectMismatch      = "subject_mismatch"
)

// ErrUnknownWorkspace is returned by a WorkspaceResolver that has no tenant
// binding for the workspace. Any other resolver error means "unavailable".
var ErrUnknownWorkspace = errors.New("egregon core: workspace has no tenant binding")

// WorkspaceResolver is the trusted source of the canonical tenant slug of a
// customer Workspace. It comes from infrastructure or application state, never
// from the Envelope or a JWT, and the slug is used as returned (no trimming of
// "root:", no normalization).
type WorkspaceResolver interface {
	TenantSlug(ctx context.Context, workspace string) (string, error)
}

type Mapper struct {
	subjects Subjects
	tenants  WorkspaceResolver
}

func NewMapper(instance string, tenants WorkspaceResolver) (*Mapper, error) {
	subjects, err := NewSubjects(instance)
	if err != nil {
		return nil, err
	}
	if tenants == nil {
		return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidResolver)
	}
	return &Mapper{subjects: subjects, tenants: tenants}, nil
}

// RecipientSubject is the subject of one resource addressed in workspace. The
// tenant slug comes from the resolver: ErrUnknownWorkspace is ClassRejected
// ReasonUnknownWorkspace, any other resolver error is ClassUnavailable
// ReasonWorkspaceUnavailable, an empty slug is ClassProtocol ReasonEmptyTenantSlug.
// A blank workspace or name, an invalid Kind, or a namespace that is blank
// (namespaced Kind) or present (cluster-scoped Kind) is ClassInvalid.
func (m *Mapper) RecipientSubject(ctx context.Context, workspace string, id Identity) (string, error) {
	if err := checkResource(id.Kind, id.Namespace, id.Name); err != nil {
		return "", err
	}
	tenant, err := m.tenantToken(ctx, workspace)
	if err != nil {
		return "", err
	}
	return m.subjects.resource(tenant, id.Kind, id.Namespace, id.Name)
}

// FilterSubject is the JetStream filter of a scope: the exact subject, or the
// same formula with "*" in the namespace and/or name positions, or in the
// tenant, namespace and name positions for ScopeKindAcrossTenants (no resolver
// call). A cluster-scoped Kind has the reserved namespace token instead of a
// namespace wildcard. The zero Scope is ClassInvalid ReasonInvalidScope.
func (m *Mapper) FilterSubject(ctx context.Context, scope Scope) (string, error) {
	if scope.shape == ScopeKindAcrossTenants {
		return m.subjects.acrossTenants(scope.kind)
	}
	if scope.shape != ScopeExact && scope.shape != ScopeKindInNamespace && scope.shape != ScopeKindInWorkspace {
		return "", invalidScope()
	}
	tenant, err := m.tenantToken(ctx, scope.workspace)
	if err != nil {
		return "", err
	}
	switch scope.shape {
	case ScopeExact:
		return m.subjects.resource(tenant, scope.kind, scope.namespace, scope.name)
	case ScopeKindInNamespace:
		return m.subjects.inNamespace(tenant, scope.kind, scope.namespace)
	default:
		return m.subjects.inTenant(tenant, scope.kind)
	}
}

// CheckDelivered verifies that the subject a message actually arrived on equals
// RecipientSubject for the verified workspace and recipient; otherwise ClassRejected
// ReasonSubjectMismatch. It is the only inbound subject comparison. Resolver
// outcomes pass through with their classes.
func (m *Mapper) CheckDelivered(ctx context.Context, workspace string, id Identity, subject string) error {
	want, err := m.RecipientSubject(ctx, workspace, id)
	if err != nil {
		return err
	}
	if subject != want {
		return failure.New(failure.StageAddress, failure.ClassRejected, ReasonSubjectMismatch)
	}
	return nil
}

func (m *Mapper) tenantToken(ctx context.Context, workspace string) (string, error) {
	if !NonBlank(workspace) {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyWorkspace)
	}
	slug, err := m.tenants.TenantSlug(ctx, workspace)
	if err != nil {
		if errors.Is(err, ErrUnknownWorkspace) {
			return "", failure.Wrap(failure.StageAddress, failure.ClassRejected, ReasonUnknownWorkspace, err)
		}
		return "", failure.Wrap(failure.StageAddress, failure.ClassUnavailable, ReasonWorkspaceUnavailable, err)
	}
	if !NonBlank(slug) {
		return "", failure.New(failure.StageAddress, failure.ClassProtocol, ReasonEmptyTenantSlug)
	}
	token, err := EncodeToken(slug)
	if err != nil {
		e, _ := failure.As(err)
		return "", failure.New(failure.StageAddress, failure.ClassProtocol, e.Reason)
	}
	return token, nil
}

func (m *Mapper) Subjects() Subjects { return m.subjects }
