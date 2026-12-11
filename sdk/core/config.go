package core

import (
	"time"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/authclient"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/credential"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsport"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jwks"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/operationjwt"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/replyjwt"
)

type JetStream = jsport.JetStream

type TokenSource = credential.Source

type FileTokenSource = credential.File

func NewFileTokenSource(path string) (*FileTokenSource, error) { return credential.NewFile(path) }

type StaticTokenSource = credential.Static

func NewStaticTokenSource(token string) (*StaticTokenSource, error) { return credential.NewStatic(token) }

type AuthServerConfig = authclient.Config

// OperationTrust is the trusted profile of operation JWTs. Algorithm must be
// explicitly "ES256"; Issuer is an https origin; Keys.URL must equal
// origin(Issuer)+"/api/egregon/auth/v1alpha1/jwks". Nothing has a default.
type OperationTrust = operationjwt.Profile

// ReplyTokenTrust is the trusted profile of reply JWTs, which the same
// AuthServer signs with the same JWKS as operation JWTs: Issuer is the https
// origin, Keys.URL must equal origin(Issuer)+"/api/egregon/auth/v1alpha1/jwks",
// and Skew is the explicit bound (0, 5m] on the clock difference between the
// AuthServer and the broker that stamps storage time. The audience is derived:
// "egregon-replies:" + Config.Instance.
type ReplyTokenTrust = replyjwt.Trust

// KeySetProfile is where and how verification keys are obtained: either an
// https JWKS URL with a CA pool and fetch timeout, or a JWKS File that the
// deployment keeps current; the cache age is bounded by 60s.
type KeySetProfile = jwks.Profile

// ExpectedResponder is the trusted identity of the service that must answer a
// call, and the trust domain AuthServer attests for it in the reply JWT: a
// ServiceAccount of the physical cluster or a kcp ServiceAccount of one logical
// cluster. See KnownRequest.
type ExpectedResponder = replyjwt.Responder

type ResponderDomain = replyjwt.Domain

const (
	// ResponderPhysical: a ServiceAccount of the physical Kubernetes cluster;
	// identity is Namespace and Name.
	ResponderPhysical = replyjwt.DomainPhysical
	// ResponderKCP: a kcp ServiceAccount; identity is Namespace, Name, UID and
	// LogicalCluster, all mandatory.
	ResponderKCP = replyjwt.DomainKCP
)

func PhysicalResponder(subject string) (ExpectedResponder, error) {
	return replyjwt.PhysicalResponder(subject)
}

// Config is the trusted process configuration of a Client. It is never taken
// from an Envelope or a token, and no field has a fixture default.
type Config struct {
	// Instance is the literal instance token of the stream subjects
	// "egregon.<instance>.>": non-empty and already canonical, that is
	// EncodeToken(Instance) == Instance (letters, digits, '_' and '-' only).
	// Core checks exactly this and does not encode it; no separate infrastructure
	// grammar validator of instance names exists.
	Instance string
	Stream    string
	JetStream JetStream
	// StreamMaxAge is the max_age of Stream: how long the broker keeps a message. It is required and positive; core
	// cannot read it with the rights of a service, so the deployment states it once (the stream's owner) and every
	// service gets that value. A command is held for execution no longer than the broker keeps it:
	// VerifiedRequest.HeldUntil is its storage time plus StreamMaxAge.
	StreamMaxAge time.Duration

	// AuthServer is the AuthServer that signs commands (operation-tokens) and
	// replies (reply-tokens). It is required: a Client without it cannot send a
	// command or a reply, so NewClient fails with ClassConfig
	// ReasonAuthServerNotConfigured, and a partially filled value is a startup
	// error as well.
	AuthServer AuthServerConfig
	// WorkloadToken authenticates this process to AuthServer, and nowhere else:
	// it is never put into a message.
	WorkloadToken TokenSource

	Operation OperationTrust
	// ReplyToken verifies the reply JWT of every reply that Replies reads. Its
	// zero value means "not configured"; Replies then refuses with ClassConfig
	// ReasonReplyTrustNotConfigured (a service that only receives commands and
	// sends replies needs no trust to read them). A partially filled value is a
	// startup error.
	ReplyToken ReplyTokenTrust

	Workspaces WorkspaceResolver

	// Now is the clock of command admission and of the key cache age. It is NOT
	// the clock of a reply's token validity: that is the broker's storage time
	// of the reply. nil means time.Now.
	Now func() time.Time
}
