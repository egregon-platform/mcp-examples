package core

import (
	"time"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/zefir01/ai-platform/services/egregon/core/agentprincipal"
	"github.com/zefir01/ai-platform/services/egregon/core/environment"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/envelope"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/operationjwt"
)

const (
	reasonUnverifiedRequest = "unverified_request"
	reasonUnverifiedCommand = "unverified_command"
)

type delivery struct {
	Stream     string
	Consumer   string
	Deliveries uint32
}

// VerifiedRequest is a command whose transport admission was verified by core,
// as one particular delivery of it. Only core creates it (from a command
// delivery that was Admitted, Expired or over the delivery limit). The zero
// value was not verified by anything: NewReplySession refuses it with
// ClassInvalid, and its accessors return empty values. It is immutable: every
// accessor returns a value or an independent copy.
type VerifiedRequest struct {
	envelope  *messagingv1alpha1.Envelope
	expiry    time.Time
	delivery  delivery
	heldUntil time.Time
	actor     environment.Actor
	hasActor  bool
	verified  bool
}

func newVerifiedRequest(in envelope.Inbound, grant operationjwt.Grant, d delivery, heldUntil time.Time) VerifiedRequest {
	actor, hasActor := actorOf(grant)
	return VerifiedRequest{envelope: clone(in.Envelope), expiry: grant.Expiry, delivery: d, heldUntil: heldUntil,
		actor: actor, hasActor: hasActor, verified: true}
}

func actorOf(grant operationjwt.Grant) (environment.Actor, bool) {
	var kind agentprincipal.Kind
	switch grant.Actor.Kind {
	case addressing.KindAgent:
		kind = agentprincipal.KindAgent
	case addressing.KindClusterAgent:
		kind = agentprincipal.KindClusterAgent
	default:
		return environment.Actor{}, false
	}
	return environment.Actor{Kind: kind, Namespace: grant.Actor.Namespace, Name: grant.Actor.Name, UID: grant.Actor.UID}, true
}

// Actor is the Agent or ClusterAgent on whose behalf the Sandbox sender sent the command, as AuthServer signed it
// from the member credential it authenticated; ok is false when the grant names none (an ExternalSandbox, a producer
// speaking for a Sandbox address, or a request core did not verify). A service resolves the sender's owner with it
// (environment.OwnerFor): a command from an ordinary Sandbox address without an actor has no determined caller.
func (v VerifiedRequest) Actor() (actor environment.Actor, ok bool) { return v.actor, v.hasActor }

// HeldUntil is the instant the broker drops the stored command: its storage time plus the max_age of the stream. It
// bounds every wait for a condition that is expected to clear (an execution slot, a table place, a recipient check, a
// FINAL reply to store): past it no delivery of the command can come and nobody waits for its outcome through the
// broker, so the wait ends, the command is not executed and the service logs it. Zero for a request core did not verify.
func (v VerifiedRequest) HeldUntil() time.Time { return v.heldUntil }

func (v VerifiedRequest) BrokerHolds(now time.Time) bool {
	return v.verified && now.Before(v.heldUntil)
}

func (v VerifiedRequest) requireVerified() error {
	if !v.verified {
		return failure.New(failure.StageReply, failure.ClassInvalid, reasonUnverifiedRequest)
	}
	return nil
}

func (v VerifiedRequest) Deliveries() uint32 { return v.delivery.Deliveries }

func (v VerifiedRequest) MaxDeliveries() uint32 { return max(v.envelope.GetMaxDeliveries(), 1) }

func (v VerifiedRequest) NewDeliveryFailure(reason messagingv1alpha1.DeliveryFailure_Reason) *messagingv1alpha1.DeliveryFailure {
	return &messagingv1alpha1.DeliveryFailure{
		Reason:     reason,
		Deliveries: v.delivery.Deliveries,
		Stream:     v.delivery.Stream,
		Consumer:   v.delivery.Consumer,
	}
}

func (v VerifiedRequest) ID() string        { return v.envelope.GetId() }
func (v VerifiedRequest) Workspace() string { return v.envelope.GetWorkspace() }
func (v VerifiedRequest) Verb() string      { return v.envelope.GetVerb() }

// Expiry is the end of the validity of the command's grant, exact to the nanosecond. Core compares it
// only with the broker's storage time of the command; it is no deadline for work, a wait or a retry,
// and a service must not compare it with its own clock.
func (v VerifiedRequest) Expiry() time.Time { return v.expiry }

func (v VerifiedRequest) Envelope() *messagingv1alpha1.Envelope { return clone(v.envelope) }

type Command struct {
	request VerifiedRequest
}

func (c Command) Request() VerifiedRequest { return c.request }

func (c Command) Envelope() *messagingv1alpha1.Envelope { return c.request.Envelope() }

type VerifiedReply struct {
	envelope *messagingv1alpha1.Envelope
	storedAt time.Time
	verified bool
}

func newVerifiedReply(in envelope.Inbound, storedAt time.Time) VerifiedReply {
	return VerifiedReply{envelope: clone(in.Envelope), storedAt: storedAt, verified: true}
}

func (v VerifiedReply) ID() string          { return v.envelope.GetId() }
func (v VerifiedReply) InReplyTo() string   { return v.envelope.GetInReplyTo() }
func (v VerifiedReply) Workspace() string   { return v.envelope.GetWorkspace() }
func (v VerifiedReply) Payload() *anypb.Any { return clone(v.envelope.GetPayload()) }

func (v VerifiedReply) Attempt() uint32 { return v.envelope.GetReply().GetAttempt() }

func (v VerifiedReply) Sequence() uint32 { return v.envelope.GetReply().GetSequence() }

func (v VerifiedReply) Kind() ReplyKind { return v.envelope.GetReply().GetKind() }

func (v VerifiedReply) StoredAt() time.Time { return v.storedAt }

func (v VerifiedReply) Envelope() *messagingv1alpha1.Envelope { return clone(v.envelope) }

// UncorrelatedReply is one reply packet that passed uncorrelated reply admission
// (UncorrelatedReplyReader). Only core creates it; the zero value was not verified
// by anything and its accessors return empty values. It is a reply and nothing
// else: it converts to no VerifiedRequest, Command or ReplyOrigin and grants
// nothing to the sender or the responder.
//
// What was verified: the reply JWT (signature, typ, iss, aud, digest of the exact
// bytes) at the JetStream storage time of the delivery; that the signed workspace
// and sender are the Envelope's; the shape of a reply; that the recipient, UID
// included, is live according to the reader's own lookup; the payload type against
// the reader's sets; the delivery subject.
//
// What was NOT verified, because no request was matched:
//   - that a request with the id InReplyTo returns was ever sent, or to whom;
//   - that the responder is the one the request addressed.
//
// Any workload that AuthServer allows to answer as some sender in the same
// Workspace can produce such a reply, at any time and in any number. The owner
// of the reader must show Sender and Responder with the event, treat InReplyTo as
// a label, and deduplicate by ID. Where a KnownRequest can exist, use Replies
// (ReplyReader), which proves both.
type UncorrelatedReply struct {
	envelope  *messagingv1alpha1.Envelope
	responder ExpectedResponder
	storedAt  time.Time
	verified  bool
}

func newUncorrelatedReply(in envelope.Inbound, responder ExpectedResponder, storedAt time.Time) UncorrelatedReply {
	return UncorrelatedReply{envelope: clone(in.Envelope), responder: responder, storedAt: storedAt, verified: true}
}

func (u UncorrelatedReply) ID() string        { return u.envelope.GetId() }
func (u UncorrelatedReply) Workspace() string { return u.envelope.GetWorkspace() }

// InReplyTo is an UNVERIFIED CORRELATION LABEL: the id the responder claims to
// answer. No request was matched, so nothing says such a request exists.
func (u UncorrelatedReply) InReplyTo() string { return u.envelope.GetInReplyTo() }

// Responder is the identity AuthServer attested for the replying workload in the signed responder claim: what the token says, not what anyone expected.
func (u UncorrelatedReply) Responder() ExpectedResponder { return u.responder }

func (u UncorrelatedReply) Sender() *messagingv1alpha1.Address { return clone(u.envelope.GetSender()) }

func (u UncorrelatedReply) Recipient() *messagingv1alpha1.Address {
	return clone(u.envelope.GetRecipient())
}

func (u UncorrelatedReply) Payload() *anypb.Any { return clone(u.envelope.GetPayload()) }

func (u UncorrelatedReply) Attempt() uint32 { return u.envelope.GetReply().GetAttempt() }

func (u UncorrelatedReply) Sequence() uint32 { return u.envelope.GetReply().GetSequence() }

func (u UncorrelatedReply) Kind() ReplyKind { return u.envelope.GetReply().GetKind() }

func (u UncorrelatedReply) StoredAt() time.Time { return u.storedAt }

func (u UncorrelatedReply) Envelope() *messagingv1alpha1.Envelope { return clone(u.envelope) }

func clone[M proto.Message](m M) M {
	if !m.ProtoReflect().IsValid() {
		return m
	}
	return proto.Clone(m).(M)
}
