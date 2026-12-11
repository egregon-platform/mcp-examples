package operationjwt

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"slices"
	"time"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jwks"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jws"
)

const (
	Type      = "egregon-operation+jwt"
	Algorithm = "ES256"
	JWKSPath  = "/api/egregon/auth/v1alpha1/jwks"
)

const (
	ReasonWrongIssuer       = "wrong_issuer"
	ReasonWrongAudience     = "wrong_audience"
	ReasonBadDigestClaim    = "bad_digest_claim"
	ReasonBadSender         = "bad_sender"
	ReasonBadActor          = "bad_actor"
	ReasonBadTimeShape      = "bad_time_shape"
	ReasonNotYetValid       = "not_yet_valid"
	ReasonDigestMismatch    = "digest_mismatch"
	ReasonSenderMismatch    = "sender_mismatch"
	ReasonWorkspaceMismatch = "workspace_mismatch"
	ReasonExpired           = "expired"
	ReasonInvalidProfile    = "invalid_operation_profile"
)

// Profile is trusted deployment configuration. There are no defaults.
type Profile struct {
	Issuer    string
	Audience  string
	Algorithm string
	Keys      jwks.Profile
}

// Validate reports ClassConfig ReasonInvalidProfile. The issuer must be written
// exactly as an https origin ("https://" + host[:port]): no path, not even "/",
// no query, fragment or userinfo. No deployment-specific host name is assumed.
func (p Profile) Validate() error {
	u, err := url.Parse(p.Issuer)
	if err != nil || u.Scheme != "https" || u.Host == "" || p.Issuer != "https://"+u.Host {
		return invalidProfile()
	}
	if p.Audience == "" || p.Algorithm != Algorithm || p.Keys.URL != p.Issuer+JWKSPath {
		return invalidProfile()
	}
	if p.Keys.Validate() != nil {
		return invalidProfile()
	}
	return nil
}

func invalidProfile() error {
	return failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidProfile)
}

// Grant is the verified content of an operation JWT. All times are exact to the
// nanosecond (time.Time built from an exact decimal, never from float64 or a
// JOSE NumericDate); the same type is used by VerifiedRequest.
type Grant struct {
	KeyID     string
	Issuer    string
	Audience  string
	IssuedAt  time.Time
	NotBefore time.Time
	Expiry    time.Time
	Workspace string
	Sender    addressing.Identity
	// Actor is the Agent or ClusterAgent the Sandbox sender acts for, signed by AuthServer only from the authenticated
	// member of a shared Sandbox (or the unambiguous owner of a single-owner one). The zero value (Kind not valid) is
	// an operation without an actor.
	Actor  addressing.Identity
	Digest [32]byte
}

var keyRules = jwks.Rules{
	Algorithms: []string{Algorithm},
	Strict:     &jwks.StrictForm{KeyType: "EC", Curve: "P-256", Algorithm: Algorithm, Use: "sig"},
}

type Verifier struct {
	profile Profile
	keys    *jwks.Source
	rules   jws.Rules
}

func NewVerifier(p Profile, now func() time.Time) (*Verifier, error) {
	return NewVerifierOfType(p, Type, now)
}

func NewVerifierOfType(p Profile, typ string, now func() time.Time) (*Verifier, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	keys, err := jwks.New(p.Keys, keyRules, now)
	if err != nil {
		return nil, err
	}
	rules := jws.Rules{Algorithms: keyRules.Algorithms, Type: typ, RejectKeyLocators: true}
	return &Verifier{profile: p, keys: keys, rules: rules}, nil
}

// Time relations to "now" are NOT checked here (Admit does), so that an authentic expired grant can be recognized after the binding checks.
// sub and principal are not read; unknown harmless claims are ignored. A malformed or unauthentic token is ClassRejected;
// an unobtainable key source is ClassUnavailable.
func (v *Verifier) Verify(ctx context.Context, compact string) (Grant, error) {
	grant, _, err := v.VerifyClaims(ctx, compact)
	return grant, err
}

func (v *Verifier) VerifyClaims(ctx context.Context, compact string) (Grant, jws.Claims, error) {
	token, err := jws.Verify(ctx, compact, v.keys, v.rules)
	if err != nil {
		return Grant{}, jws.Claims{}, err
	}
	claims := token.Claims
	grant, err := v.readGrant(token.Header.KeyID, claims)
	if err != nil {
		return Grant{}, jws.Claims{}, err
	}
	return grant, claims, nil
}

func (v *Verifier) readGrant(keyID string, claims jws.Claims) (Grant, error) {

	issuer, err := claims.String("iss")
	if err != nil {
		return Grant{}, err
	}
	if issuer != v.profile.Issuer {
		return Grant{}, reject(ReasonWrongIssuer)
	}
	audience, err := claims.String("aud")
	if err != nil {
		return Grant{}, err
	}
	if audience != v.profile.Audience {
		return Grant{}, reject(ReasonWrongAudience)
	}
	issuedAt, err := claims.Time("iat")
	if err != nil {
		return Grant{}, err
	}
	notBefore, err := claims.Time("nbf")
	if err != nil {
		return Grant{}, err
	}
	expiry, err := claims.Time("exp")
	if err != nil {
		return Grant{}, err
	}
	workspace, err := claims.String("workspace")
	if err != nil {
		return Grant{}, err
	}
	sender, err := senderOf(claims)
	if err != nil {
		return Grant{}, err
	}
	actor, err := actorOf(claims, sender)
	if err != nil {
		return Grant{}, err
	}
	digest, err := digestOf(claims)
	if err != nil {
		return Grant{}, err
	}
	if !notBefore.Equal(issuedAt) || !expiry.After(issuedAt) {
		return Grant{}, reject(ReasonBadTimeShape)
	}
	return Grant{
		KeyID:     keyID,
		Issuer:    issuer,
		Audience:  audience,
		IssuedAt:  issuedAt,
		NotBefore: notBefore,
		Expiry:    expiry,
		Workspace: workspace,
		Sender:    sender,
		Actor:     actor,
		Digest:    digest,
	}, nil
}

func reject(reason string) *failure.Error {
	return failure.New(failure.StageGrant, failure.ClassRejected, reason)
}

func senderOf(claims jws.Claims) (addressing.Identity, error) {
	return identityOf(claims, "sender", ReasonBadSender)
}

func actorOf(claims jws.Claims, sender addressing.Identity) (addressing.Identity, error) {
	if !slices.Contains(claims.Names(), "actor") {
		return addressing.Identity{}, nil
	}
	actor, err := identityOf(claims, "actor", ReasonBadActor)
	if err != nil {
		return addressing.Identity{}, err
	}
	if (actor.Kind != addressing.KindAgent && actor.Kind != addressing.KindClusterAgent) || actor.UID == "" ||
		sender.Kind != addressing.KindSandbox {
		return addressing.Identity{}, reject(ReasonBadActor)
	}
	return actor, nil
}

func identityOf(claims jws.Claims, member, reason string) (addressing.Identity, error) {
	bad := reject(reason)
	object, err := claims.Object(member)
	if err != nil {
		return addressing.Identity{}, bad
	}
	branches := object.Names()
	if len(branches) != 1 {
		return addressing.Identity{}, bad
	}
	kind, known := addressing.KindFromOneofName(branches[0])
	if !known {
		return addressing.Identity{}, bad
	}
	ref, err := object.Object(branches[0])
	if err != nil {
		return addressing.Identity{}, bad
	}
	wantNames := []string{"name", "namespace", "uid"}
	if kind.ClusterScoped() {
		wantNames = []string{"name", "uid"}
	}
	if !slices.Equal(ref.Names(), wantNames) {
		return addressing.Identity{}, bad
	}
	namespace := ""
	if !kind.ClusterScoped() {
		if namespace, err = ref.String("namespace"); err != nil || namespace == "" {
			return addressing.Identity{}, bad
		}
	}
	name, err := ref.String("name")
	if err != nil || name == "" {
		return addressing.Identity{}, bad
	}
	uid, err := ref.String("uid")
	if err != nil {
		return addressing.Identity{}, bad
	}
	return addressing.Identity{Kind: kind, Namespace: namespace, Name: name, UID: uid}, nil
}

func digestOf(claims jws.Claims) ([32]byte, error) {
	var digest [32]byte
	text, err := claims.String("sha256")
	if err != nil {
		return digest, err
	}
	if len(text) != 2*len(digest) {
		return digest, reject(ReasonBadDigestClaim)
	}
	for i := 0; i < len(text); i++ {
		if c := text[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return digest, reject(ReasonBadDigestClaim)
		}
	}
	if _, err := hex.Decode(digest[:], []byte(text)); err != nil {
		return digest, reject(ReasonBadDigestClaim)
	}
	return digest, nil
}

// CheckBody compares Digest with SHA-256 of value, the exact bytes received (or
// sent) as Any.value; the Envelope is never re-marshalled for this.
// ClassRejected ReasonDigestMismatch.
func (g Grant) CheckBody(value []byte) error {
	if sha256.Sum256(value) != g.Digest {
		return failure.New(failure.StageGrant, failure.ClassRejected, ReasonDigestMismatch)
	}
	return nil
}

func (g Grant) CheckBinding(workspace string, sender addressing.Identity) error {
	if workspace != g.Workspace {
		return failure.New(failure.StageGrant, failure.ClassRejected, ReasonWorkspaceMismatch)
	}
	if sender != g.Sender {
		return failure.New(failure.StageGrant, failure.ClassRejected, ReasonSenderMismatch)
	}
	return nil
}

type Admission uint8

const (
	AdmissionActive Admission = iota + 1
	AdmissionExpired
)

// Admit applies the recipient-side relations with zero leeway at the instant now,
// which for a command is the broker's storage time of the message: iat or nbf after
// now is ClassRejected ReasonNotYetValid; now < Expiry is AdmissionActive;
// otherwise AdmissionExpired.
func (g Grant) Admit(now time.Time) (Admission, error) {
	if now.Before(g.IssuedAt) || now.Before(g.NotBefore) {
		return 0, failure.New(failure.StageAdmit, failure.ClassRejected, ReasonNotYetValid)
	}
	if now.Before(g.Expiry) {
		return AdmissionActive, nil
	}
	return AdmissionExpired, nil
}

// RequireUnexpired is the local check of a freshly issued grant (send): now before
// Expiry, otherwise ClassRejected ReasonExpired. iat and nbf are not compared with the
// sender's clock: it need not be the issuer's (a Sandbox runs in its own VM, whose clock
// can lag the host's by milliseconds), and the recipient compares them with the broker's
// storage time in Admit.
func (g Grant) RequireUnexpired(now time.Time) error {
	if now.Before(g.Expiry) {
		return nil
	}
	return failure.New(failure.StageStart, failure.ClassRejected, ReasonExpired)
}
