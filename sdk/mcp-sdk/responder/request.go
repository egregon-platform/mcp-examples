package responder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"

	"github.com/zefir01/ai-platform/services/egregon/core"
	"github.com/zefir01/ai-platform/services/egregon/core/environment"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/internal/abi"
)

// Handler is the service's part of the lifecycle: the checks between the admission of a command and its effect, and the
// effect. It is called only for a command Core admitted.
type Handler interface {
	// Prepare is called after the command has an execution slot, with the context of the Responder. It runs the
	// service's pre-effect checks and answers with exactly one Decision. The command is held with InProgress while
	// Prepare runs, so it may wait for conditions that are expected to clear, for as long as the broker keeps the
	// message and the Responder runs (see Request.StartGate). The last check before the effect is a StartGate.
	Prepare(ctx context.Context, request Request) Decision
}

// Invoke is the effect of an admitted command. It is called at most once per delivered command in this process, never
// retried after a timeout, an error or an unknown outcome, except that an error wrapping ErrRedeliver gives the command
// back to the broker. A non-nil error means no Outcome could be produced and the effect may or may not have happened. ctx ends on shutdown and at Policy.InvokeTimeout.
type Invoke func(ctx context.Context) (Outcome, error)

// ErrRedeliver, wrapped in the error of an Invoke, says that the effect is not concluded and that the same command
// completes it: the Responder answers nothing, forgets that the effect started, and the delivery is negatively
// acknowledged with Policy.RetryDelay, so the broker delivers the command again (a delivery past the sender's
// max_deliveries is refused as usual). The effect must be safe to run again from the redelivery of the same command.
var ErrRedeliver = errors.New("the effect is not concluded and the command is delivered again")

type decisionKind uint8

const (
	decisionProceed decisionKind = iota + 1
	decisionRefuse
	decisionInterrupted
	// decisionBrokerReleased: the broker no longer holds the command (see core.VerifiedRequest.HeldUntil).
	decisionBrokerReleased
)

// Decision is what Prepare decides for a command. The zero Decision is invalid and is answered with a refusal.
type Decision struct {
	kind    decisionKind
	invoke  Invoke
	refusal Outcome
	// releasable: the effect is released when the Responder stops (see ProceedReleasable).
	releasable bool
}

// Proceed starts the effect: the Responder calls invoke once.
func Proceed(invoke Invoke) Decision { return Decision{kind: decisionProceed, invoke: invoke} }

// ProceedReleasable starts the effect like Proceed, for a call that can be given up at the stop of the Responder and
// continued by the next delivery, and that therefore must not hold the shutdown drain (Policy.ShutdownDrain is sized
// for the effects that must finish). When the Responder's context ends, the context of invoke ends at once instead
// of after the drain. If invoke then returns an error, the call is released: it is neither answered nor acknowledged,
// and the broker delivers it again when its acknowledgement wait ends, to this service's next process. An invoke that
// has already produced its Outcome is answered as usual. invoke must be safe to run again from a redelivery of the
// same command.
func ProceedReleasable(invoke Invoke) Decision {
	return Decision{kind: decisionProceed, invoke: invoke, releasable: true}
}

// Refuse answers the command with a local refusal before any effect. reason must be one of the Reason constants.
func Refuse(reason Reason, message string) Decision {
	return Decision{kind: decisionRefuse, refusal: refusal(reason, message, false)}
}

// RefuseRedelivered answers a command that the broker delivered again (a delivery count above 1) before any effect
// with ReasonRedelivered, whose Outcome says that the effect's outcome is unknown. It is for a handler whose effect an
// earlier delivery, in this or another process, may already have run: the started registry of the Responder protects
// only against a redelivery to the same process, and the handler has no record of what a previous process did. Like
// Refuse it is decided before the effect, so a reply that cannot be stored is stored again by the redelivery.
func RefuseRedelivered(message string) Decision {
	return Decision{kind: decisionRefuse, refusal: refusal(ReasonRedelivered, message, true)}
}

// RefuseWith answers the command before any effect with an Outcome that the service encoded itself (Answer): the
// refusals of a Codec's own contract. Under the tool_call contract it answers with a complete Result that needs no
// effect, such as the help of a tool. Like Refuse it is a decision made before the effect, so a command whose answer
// cannot be stored is held, and the call is recorded with the class of the Outcome.
func RefuseWith(out Outcome) Decision { return Decision{kind: decisionRefuse, refusal: out} }

// Interrupted ends the command because shutdown or unassignment took the work away: it is neither answered nor
// acknowledged, and the broker delivers it again when its acknowledgement wait ends.
func Interrupted() Decision { return Decision{kind: decisionInterrupted} }

// brokerReleased ends the command because the broker no longer holds it: nothing is executed and nothing is answered.
func brokerReleased() Decision { return Decision{kind: decisionBrokerReleased} }

// ToolRequest is a decoded CallToolRequest: the exact JSON-object text of the arguments (nil when the caller sent
// none) and the Secret the caller selected through credentials_binding (nil when it selected none).
type ToolRequest = abi.Request

// SecretRef is a full reference to a Secret named by Envelope.resources.
type SecretRef = abi.SecretRef

// Request is one admitted command as the Handler sees it. Everything in it was verified by Core from the signed
// command: nothing is reconstructed from arguments or taken from the unverified part of the message.
type Request struct {
	responder *Responder
	command   core.Command
	attempt   int
	progress  Progress
}

// Verified is the verified request of this delivery.
func (q Request) Verified() core.VerifiedRequest { return q.command.Request() }

// Envelope is an independent copy of the verified command Envelope: Id, Workspace, Sender, Recipient, Verb, Resources,
// Payload.
func (q Request) Envelope() *messagingv1alpha1.Envelope { return q.command.Envelope() }

// CallID is the id of the command Envelope; it is stable across redeliveries and suits idempotency keys.
func (q Request) CallID() string { return q.command.Request().ID() }

// Workspace is Envelope.workspace, the logical kcp Workspace of every address and resource reference of the command.
func (q Request) Workspace() string { return q.command.Request().Workspace() }

// Sender is the verified sender Address.
func (q Request) Sender() *messagingv1alpha1.Address { return q.command.Envelope().GetSender() }

// Actor is the Agent or ClusterAgent AuthServer verified as the member that sent the command from a Sandbox; ok is
// false when the grant names none. A caller of a shared Sandbox is identified by it and by nothing else.
func (q Request) Actor() (environment.Actor, bool) { return q.command.Request().Actor() }

// Recipient is the verified recipient Address.
func (q Request) Recipient() *messagingv1alpha1.Address { return q.command.Envelope().GetRecipient() }

// Verb is Envelope.verb: for a tool call, the exact tool name.
func (q Request) Verb() string { return q.command.Request().Verb() }

// Resources are the Envelope.resources bindings: local binding name to the typed resource the sender selected.
func (q Request) Resources() map[string]*messagingv1alpha1.ResourceRef {
	return q.command.Envelope().GetResources()
}

// Attempt is the JetStream delivery count of the command, 1 for the first delivery. A value above 1 means an earlier
// delivery was lost or not acknowledged and an effect may already have happened in another process.
func (q Request) Attempt() int { return q.attempt }

// Decode reads the CallToolRequest of the command. The tool name is Verb and is not repeated in the payload;
// credentials_binding is resolved against Resources and must name a Secret. An error is the caller's violation of the
// tool_call contract and is answered with a local refusal (ReasonInvalidRequest).
func (q Request) Decode() (ToolRequest, error) { return abi.DecodeRequest(q.command.Envelope()) }

// Progress is the PROGRESS channel of this delivery. It is usable while the effect runs.
func (q Request) Progress() Progress { return q.progress }

// RecipientCheck is the service's proof that the addressed recipient is still served by this process. It returns nil
// when it is, a *NotServedError when it is proven not to be, and any other error when nothing could be established.
type RecipientCheck func(ctx context.Context) error

// NotServedError is the answer of a RecipientCheck that proved the recipient is not served. Message is sent to the
// caller as the text of the local refusal ReasonNotServed.
type NotServedError struct{ Message string }

func (e *NotServedError) Error() string { return e.Message }

// StartGate is the check that stands directly before an effect (the service calls it for its non-live and for its
// live check of the recipient, the last one right before it returns Proceed). It repeats check until it gives an
// answer:
//
//   - the Responder is shutting down: Interrupted;
//   - check proved the recipient is not served: Refuse(ReasonNotServed, ...);
//   - check could not establish it: the command stays held with InProgress and check is repeated with the backoff.
//
// When ok is true the recipient was proven and the decision is empty; otherwise Prepare returns the decision. The
// command was admitted by the broker's storage time and keeps that verdict on every delivery, so the wait has no
// deadline of its own: only the broker ends it, by dropping the message (VerifiedRequest.HeldUntil), and the command is then
// not executed.
func (q Request) StartGate(ctx context.Context, check RecipientCheck) (decision Decision, ok bool) {
	r := q.responder
	backoff := Backoff(r.policy.MaxBackoff)
	for {
		if ctx.Err() != nil {
			return Interrupted(), false
		}
		if !q.command.Request().BrokerHolds(r.pool.now()) {
			return brokerReleased(), false
		}
		err := check(ctx)
		var notServed *NotServedError
		switch {
		case err == nil:
		case errors.As(err, &notServed):
			return Refuse(ReasonNotServed, notServed.Message), false
		default:
			if ctx.Err() != nil {
				return Interrupted(), false
			}
			r.log.Warn("whether the recipient is served could not be verified; the command is held and the check repeated",
				"error", err.Error())
			switch r.pauseHeld(&backoff, q.command.Request()) {
			case endNone:
			case endBrokerReleased:
				return brokerReleased(), false
			default:
				return Interrupted(), false
			}
			continue
		}
		break
	}
	return Decision{}, true
}

// ProgressKind says what a PROGRESS reply of a call carries.
type ProgressKind uint8

const (
	// ProgressNotification is an MCP notifications/progress (ToolProgress).
	ProgressNotification ProgressKind = iota + 1
	// InitialAcceptance is an early CallToolResult that is not the outcome of the call (CallToolResponse).
	InitialAcceptance
)

// ProgressReply is one PROGRESS reply as the handler gave it: JSON is the params object of a notifications/progress
// for ProgressNotification and a CallToolResult for InitialAcceptance, unchanged.
type ProgressReply struct {
	Kind ProgressKind
	JSON json.RawMessage
}

// ErrProgressUnavailable is returned by a Progress that has no reply channel.
var ErrProgressUnavailable = errors.New("the call has no reply channel for progress")

// Progress sends the PROGRESS replies of one delivery. The zero Progress has no channel.
type Progress struct {
	send func(ctx context.Context, reply ProgressReply) error
}

// NewProgress returns a Progress that hands every reply to send; a nil send gives the zero Progress. The Responder
// builds the Progress of a delivery itself; this is for the tests of a Handler, which have no delivery.
func NewProgress(send func(ctx context.Context, reply ProgressReply) error) Progress {
	return Progress{send: send}
}

// Notify sends one PROGRESS reply whose content is the params object of an MCP notifications/progress, as JSON text
// and unchanged. It is informational: published once with no retry, and a returned error means this notification was
// not (provably) delivered. It may be called from several goroutines, and fails once the call is concluded.
func (p Progress) Notify(ctx context.Context, paramsJSON json.RawMessage) error {
	if p.send == nil {
		return ErrProgressUnavailable
	}
	if err := abi.ValidateProgressParams(paramsJSON); err != nil {
		return fmt.Errorf("responder: progress params: %w", err)
	}
	return p.send(ctx, ProgressReply{Kind: ProgressNotification, JSON: paramsJSON})
}

// Accept sends one PROGRESS reply whose payload is a CallToolResponse carrying resultJSON, a complete CallToolResult:
// the early acceptance of an operation that finishes later. It is not the outcome of the call. Like Notify it is
// published once with no retry.
func (p Progress) Accept(ctx context.Context, resultJSON json.RawMessage) error {
	if p.send == nil {
		return ErrProgressUnavailable
	}
	if err := abi.ValidateResult(resultJSON); err != nil {
		return fmt.Errorf("responder: initial acceptance is not a CallToolResult: %w", err)
	}
	return p.send(ctx, ProgressReply{Kind: InitialAcceptance, JSON: resultJSON})
}
