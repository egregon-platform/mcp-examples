// A reply JWT has the claim shape of an operation JWT plus the signed responder claim, and its time is judged against the broker's storage time
// of the reply, not against the reader's clock.
package replyjwt

import (
	"context"
	"strings"
	"time"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jwks"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jws"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/operationjwt"
)

const (
	Type           = "egregon-reply+jwt"
	AudiencePrefix = "egregon-replies:"
	MaxSkew        = 5 * time.Minute

	serviceAccountPrefix = "system:serviceaccount:"
)

const (
	ReasonBadResponder           = "bad_responder"
	ReasonTrustDomainMismatch    = "trust_domain_mismatch"
	ReasonResponderMismatch      = "responder_mismatch"
	ReasonResponderUIDMismatch   = "responder_uid_mismatch"
	ReasonLogicalClusterMismatch = "logical_cluster_mismatch"
	ReasonNotYetValid            = "not_yet_valid"
	ReasonExpired                = "expired"
	ReasonInvalidTrust           = "invalid_reply_trust"
	ReasonInvalidExpected        = "invalid_expected_responder"
)

type Trust struct {
	Issuer string
	Keys   jwks.Profile
	// Skew bounds the clock difference between the AuthServer that stamped the
	// token and the broker that stamped the storage time. Required, in (0, MaxSkew].
	Skew time.Duration
}

type Domain string

const (
	DomainPhysical Domain = "physical"
	DomainKCP      Domain = "kcp"
)

// Responder is the identity of the service that answered a call: the signed
// responder claim of a reply JWT, and the identity a caller expects. Nothing in
// an expectation comes from a received packet.
//
// DomainPhysical: Namespace and Name; UID and LogicalCluster must be empty.
// DomainKCP: Namespace, Name, UID and LogicalCluster are all mandatory; an
// empty value is a configuration error, never a wildcard, because the same
// namespace/name pair exists in many logical clusters.
type Responder struct {
	Domain         Domain
	Namespace      string
	Name           string
	UID            string
	LogicalCluster string
}

func PhysicalResponder(subject string) (Responder, error) {
	rest, ok := strings.CutPrefix(subject, serviceAccountPrefix)
	if ok {
		namespace, name, ok := strings.Cut(rest, ":")
		if ok && namespace != "" && name != "" && !strings.Contains(name, ":") {
			return Responder{Domain: DomainPhysical, Namespace: namespace, Name: name}, nil
		}
	}
	return Responder{}, invalidExpected()
}

func invalidExpected() error {
	return failure.New(failure.StageReply, failure.ClassProtocol, ReasonInvalidExpected)
}

func (r Responder) Validate() error {
	if r.Namespace == "" || r.Name == "" || strings.Contains(r.Namespace, ":") || strings.Contains(r.Name, ":") {
		return invalidExpected()
	}
	switch r.Domain {
	case DomainPhysical:
		if r.UID != "" || r.LogicalCluster != "" {
			return invalidExpected()
		}
	case DomainKCP:
		if r.UID == "" || r.LogicalCluster == "" {
			return invalidExpected()
		}
	default:
		return invalidExpected()
	}
	return nil
}

type Grant struct {
	operationjwt.Grant
	Responder Responder
	skew      time.Duration
}

type Verifier struct {
	inner *operationjwt.Verifier
	skew  time.Duration
}

func NewVerifier(instance string, t Trust, now func() time.Time) (*Verifier, error) {
	if instance == "" || t.Skew <= 0 || t.Skew > MaxSkew {
		return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidTrust)
	}
	profile := operationjwt.Profile{
		Issuer:    t.Issuer,
		Audience:  AudiencePrefix + instance,
		Algorithm: operationjwt.Algorithm,
		Keys:      t.Keys,
	}
	inner, err := operationjwt.NewVerifierOfType(profile, Type, now)
	if err != nil {
		if e, ok := failure.As(err); ok && e.Class == failure.ClassConfig {
			return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidTrust)
		}
		return nil, err
	}
	return &Verifier{inner: inner, skew: t.Skew}, nil
}

// The body digest, the workspace/sender binding (Grant.CheckBody, Grant.CheckBinding), the responder expectation (CheckResponder) and the time
// (CheckStoredAt) are separate steps because they depend on the received packet and the known request.
func (v *Verifier) Verify(ctx context.Context, compact string) (Grant, error) {
	grant, claims, err := v.inner.VerifyClaims(ctx, compact)
	if err != nil {
		return Grant{}, err
	}
	responder, err := responderOf(claims)
	if err != nil {
		return Grant{}, err
	}
	return Grant{Grant: grant, Responder: responder, skew: v.skew}, nil
}

func reject(reason string) *failure.Error {
	return failure.New(failure.StageGrant, failure.ClassRejected, reason)
}

func responderOf(claims jws.Claims) (Responder, error) {
	bad := reject(ReasonBadResponder)
	object, err := claims.Object("responder")
	if err != nil {
		return Responder{}, bad
	}
	want := []string{"domain", "logical_cluster", "name", "namespace", "uid"}
	names := object.Names()
	if len(names) != len(want) {
		return Responder{}, bad
	}
	for i := range want {
		if names[i] != want[i] {
			return Responder{}, bad
		}
	}
	var r Responder
	var domain string
	for _, field := range []struct {
		name   string
		target *string
	}{
		{"domain", &domain}, {"namespace", &r.Namespace}, {"name", &r.Name}, {"uid", &r.UID}, {"logical_cluster", &r.LogicalCluster},
	} {
		if *field.target, err = object.String(field.name); err != nil {
			return Responder{}, bad
		}
	}
	r.Domain = Domain(domain)
	if r.Validate() != nil {
		return Responder{}, bad
	}
	return r, nil
}

func (g Grant) CheckResponder(expected Responder) error {
	if err := expected.Validate(); err != nil {
		return err
	}
	switch {
	case g.Responder.Domain != expected.Domain:
		return reject(ReasonTrustDomainMismatch)
	case g.Responder.Namespace != expected.Namespace || g.Responder.Name != expected.Name:
		return reject(ReasonResponderMismatch)
	case g.Responder.UID != expected.UID:
		return reject(ReasonResponderUIDMismatch)
	case g.Responder.LogicalCluster != expected.LogicalCluster:
		return reject(ReasonLogicalClusterMismatch)
	}
	return nil
}

// CheckStoredAt judges the token at the broker's storage time of the reply
// (never at the reader's "now"): iat - skew <= stored <= exp + skew, and the
// same lower bound for nbf. A reply stored while its token was valid therefore
// stays verifiable after an offline period of the reader.
func (g Grant) CheckStoredAt(stored time.Time) error {
	if stored.Before(g.IssuedAt.Add(-g.skew)) || stored.Before(g.NotBefore.Add(-g.skew)) {
		return reject(ReasonNotYetValid)
	}
	if stored.After(g.Expiry.Add(g.skew)) {
		return reject(ReasonExpired)
	}
	return nil
}
