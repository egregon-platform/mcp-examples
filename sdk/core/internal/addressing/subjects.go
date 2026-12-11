package addressing

import (
	"strings"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
)

// ClusterNamespaceToken fills the namespace position of the subject of a
// cluster-scoped Kind. EncodeToken always follows "%" with two uppercase hex
// digits, so it can never produce this token from any namespace; it exists only
// in subjects and filters and is not a namespace anywhere else (Address, SAR,
// lifetime keys).
const ClusterNamespaceToken = "%cluster"

const (
	subjectRoot   = "egregon"
	subjectTenant = "tenant"
	wildcard      = "*"
	allTokens     = ">"
)

// Subjects is the connection-free resource -> subject/filter formula
//
//	egregon.<instance>.tenant.<tenant_slug>.<namespace>.<Kind>.<name>
//
// for a caller that already holds the canonical tenant slug (for example the
// broker permission builder of AuthServer). Mapper uses the same unexported
// builders for sending, consumers and delivered-subject checks, so there is
// one formula. The instance must be non-empty and already canonical
// (EncodeToken(instance) == instance): it is not encoded, because the instance
// stream captures the raw "egregon.<instance>.>". Tenant slug, namespace and
// name are always passed through EncodeToken. UID is never part of a subject.
// A cluster-scoped Kind has no namespace: ClusterNamespaceToken stands in its
// position. The stream name is not computed here.
type Subjects struct {
	instance string
}

func NewSubjects(instance string) (Subjects, error) {
	if token, err := EncodeToken(instance); err != nil || token != instance {
		return Subjects{}, failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidInstance)
	}
	return Subjects{instance: instance}, nil
}

func (s Subjects) Resource(tenantSlug string, kind Kind, namespace, name string) (string, error) {
	tenant, err := tenantSlugToken(tenantSlug)
	if err != nil {
		return "", err
	}
	return s.resource(tenant, kind, namespace, name)
}

func (s Subjects) KindInNamespace(tenantSlug string, kind Kind, namespace string) (string, error) {
	tenant, err := tenantSlugToken(tenantSlug)
	if err != nil {
		return "", err
	}
	return s.inNamespace(tenant, kind, namespace)
}

func (s Subjects) KindInTenant(tenantSlug string, kind Kind) (string, error) {
	tenant, err := tenantSlugToken(tenantSlug)
	if err != nil {
		return "", err
	}
	return s.inTenant(tenant, kind)
}

func (s Subjects) KindAcrossTenants(kind Kind) (string, error) {
	return s.acrossTenants(kind)
}

func (s Subjects) AllInTenant(tenantSlug string) (string, error) {
	tenant, err := tenantSlugToken(tenantSlug)
	if err != nil {
		return "", err
	}
	return strings.Join([]string{subjectRoot, s.instance, subjectTenant, tenant, allTokens}, "."), nil
}

func (s Subjects) join(tenant, namespace, kind, name string) string {
	return strings.Join([]string{subjectRoot, s.instance, subjectTenant, tenant, namespace, kind, name}, ".")
}

func (s Subjects) resource(tenantToken string, kind Kind, namespace, name string) (string, error) {
	if err := checkResource(kind, namespace, name); err != nil {
		return "", err
	}
	namespaceToken, err := namespaceTokenOf(kind, namespace)
	if err != nil {
		return "", err
	}
	nameToken, err := EncodeToken(name)
	if err != nil {
		return "", err
	}
	return s.join(tenantToken, namespaceToken, kind.String(), nameToken), nil
}

func (s Subjects) inNamespace(tenantToken string, kind Kind, namespace string) (string, error) {
	if kind.ClusterScoped() {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonClusterScopedKind)
	}
	if !kind.Valid() {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonUnknownAddressCase)
	}
	if !NonBlank(namespace) {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyNamespace)
	}
	namespaceToken, err := EncodeToken(namespace)
	if err != nil {
		return "", err
	}
	return s.join(tenantToken, namespaceToken, kind.String(), wildcard), nil
}

func (s Subjects) inTenant(tenantToken string, kind Kind) (string, error) {
	if !kind.Valid() {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonUnknownAddressCase)
	}
	return s.join(tenantToken, namespaceFilterToken(kind), kind.String(), wildcard), nil
}

func (s Subjects) acrossTenants(kind Kind) (string, error) {
	if !kind.Valid() {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonUnknownAddressCase)
	}
	return s.join(wildcard, namespaceFilterToken(kind), kind.String(), wildcard), nil
}

func namespaceTokenOf(kind Kind, namespace string) (string, error) {
	if kind.ClusterScoped() {
		return ClusterNamespaceToken, nil
	}
	return EncodeToken(namespace)
}

func namespaceFilterToken(kind Kind) string {
	if kind.ClusterScoped() {
		return ClusterNamespaceToken
	}
	return wildcard
}

func tenantSlugToken(slug string) (string, error) {
	if !NonBlank(slug) {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyTenantSlug)
	}
	return EncodeToken(slug)
}
