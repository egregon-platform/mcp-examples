package core

import (
	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/termreason"
)

type AdvisoryEvent = addressing.AdvisoryEvent

const (
	AdvisoryMsgTerminated   = addressing.AdvisoryMsgTerminated
	AdvisoryConsumerDeleted = addressing.AdvisoryConsumerDeleted
)

type AdvisoryCapture = addressing.AdvisoryCapture

const (
	ReasonNotAnAdvisorySubject  = addressing.ReasonNotAnAdvisorySubject
	ReasonAdvisoryBodyMismatch  = addressing.ReasonAdvisoryBodyMismatch
	ReasonMalformedAdvisoryBody = addressing.ReasonMalformedAdvisoryBody
)

// NativeDeliveryFailure is what a stored native advisory says about a command.
//
// Failure is built by the CLIENT from the broker's advisory read from the
// protected advisory scope. It is never signed by a responder and carries no
// authority beyond that scope: it changes the outcome of a request only after the
// caller matches it against its own persisted request with Concerns (the request id
// and the addressee Core wrote into the reason). A DELETED advisory names no request:
// it concerns every open request of the caller to that consumer's target.
type NativeDeliveryFailure struct {
	Event             AdvisoryEvent
	ConsumerTokens    []string
	TerminationReason string
	// RequestID and Cause are what Core wrote into the reason when it terminated the delivery (AckHandle.Term,
	// AckHandle.TermBecause): the Envelope id of the terminated message and why it was terminated. RequestID is
	// empty when the packet did not decode; Cause is nil when the reason was not written by Core.
	//
	// Recipient is the addressee of that message (the resource, without a UID); nil when the packet did not decode or
	// the reason was not written by Core. Whether the termination is the fate of a given request is decided by
	// Concerns, which is the only rule a sender applies.
	RequestID string
	Recipient *messagingv1alpha1.Address
	Cause     *TermCause
	Failure   *messagingv1alpha1.DeliveryFailure
}

type TermCause struct{ Stage, Class, Reason string }

func ParseNativeDeliveryFailure(subjects Subjects, subject string, body []byte) (NativeDeliveryFailure, error) {
	advisory, err := subjects.ParseAdvisory(subject, body)
	if err != nil {
		return NativeDeliveryFailure{}, err
	}
	var reason messagingv1alpha1.DeliveryFailure_Reason
	switch advisory.Event {
	case AdvisoryMsgTerminated:
		reason = messagingv1alpha1.DeliveryFailure_TERMINATED
	case AdvisoryConsumerDeleted:
		reason = messagingv1alpha1.DeliveryFailure_CONSUMER_DELETED
	default:
		return NativeDeliveryFailure{}, failure.New(failure.StageRead, failure.ClassRejected, ReasonNotAnAdvisorySubject)
	}
	if advisory.Deliveries > uint64(^uint32(0)) {
		return NativeDeliveryFailure{}, failure.New(failure.StageRead, failure.ClassRejected, ReasonMalformedAdvisoryBody)
	}
	out := NativeDeliveryFailure{
		Event:             advisory.Event,
		ConsumerTokens:    advisory.ConsumerTokens,
		TerminationReason: advisory.Reason,
		Failure: &messagingv1alpha1.DeliveryFailure{
			Reason:     reason,
			Deliveries: uint32(advisory.Deliveries),
			Stream:     advisory.Stream,
			Consumer:   advisory.Consumer,
		},
	}
	if advisory.Event == AdvisoryMsgTerminated {
		if parsed, err := termreason.Parse(advisory.Reason); err == nil {
			out.RequestID = parsed.RequestID
			out.Cause = &TermCause{Stage: parsed.Cause.Stage, Class: parsed.Cause.Class, Reason: parsed.Cause.Reason}
			if parsed.Recipient != (termreason.Recipient{}) {
				kind, ok := addressing.KindFromOneofName(parsed.Recipient.Kind)
				if !ok {
					return NativeDeliveryFailure{}, failure.New(failure.StageRead, failure.ClassRejected, ReasonMalformedAdvisoryBody)
				}
				if out.Recipient, err = addressing.AddressOf(addressing.Identity{Kind: kind, Namespace: parsed.Recipient.Namespace, Name: parsed.Recipient.Name}); err != nil {
					return NativeDeliveryFailure{}, failure.New(failure.StageRead, failure.ClassRejected, ReasonMalformedAdvisoryBody)
				}
			}
		}
	}
	return out, nil
}

// Concerns reports whether this advisory is the termination of the request a sender made: a MSG_TERMINATED whose
// reason Core wrote names the same Envelope id and the same addressee resource (kind, namespace, name; the UID is not
// compared). It is the one rule a sender applies; it never compares consumer names or stream numbers. A termination
// that carries no id or no addressee (the packet did not decode, or the reason is not Core's) concerns no request.
func (f NativeDeliveryFailure) Concerns(requestID string, recipient *messagingv1alpha1.Address) bool {
	if f.Event != AdvisoryMsgTerminated || requestID == "" || f.RequestID != requestID || f.Recipient == nil {
		return false
	}
	want, err := addressing.IdentityOf(recipient)
	if err != nil {
		return false
	}
	got, err := addressing.IdentityOf(f.Recipient)
	if err != nil {
		return false
	}
	want.UID, got.UID = "", ""
	return want == got
}

// TerminationReason is the text Core writes as the reason of a termination; Core is the only owner of that format. It lets a test of a service build the MSG_TERMINATED advisory a broker would store without copying the format.
func TerminationReason(requestID string, recipient *messagingv1alpha1.Address, cause TermCause) (string, error) {
	id, err := addressing.IdentityOf(recipient)
	if err != nil {
		return "", err
	}
	return termreason.Format(termreason.Reason{
		RequestID: requestID,
		Recipient: termRecipient(id),
		Cause:     termreason.Cause{Stage: cause.Stage, Class: cause.Class, Reason: cause.Reason},
	}), nil
}
