package responder

import (
	"errors"

	"google.golang.org/protobuf/types/known/anypb"

	"github.com/zefir01/ai-platform/services/egregon/core"
)

// Codec is the wire contract of a service that does not speak tool_call (egregon.tool_call.v1alpha1, which is what a
// Responder speaks when Config.Codec is nil). It is the whole of what the delivery lifecycle needs to know about the
// service's payloads, and nothing else about them:
//
//   - the one payload type_url that Core admits for a command; the handler decodes the payload itself;
//   - how a refusal that the Responder itself makes (Reason) is written as the FINAL payload of that contract. The
//     FINAL of the handler's own outcomes is Answer, encoded by the service; a DeliveryFailure FINAL (expired,
//     delivery limit) is Core's and stays the same in every contract.
//
// Under a Codec the tool_call outcomes (Result, RPCError, LocalRefusal) are invalid, and so is the PROGRESS channel:
// Request.Progress sends tool_call payloads.
type Codec struct {
	// RequestTypeURL is the payload type_url of the command, compared by Core as a string.
	RequestTypeURL string
	// Refusal encodes one refusal of the Responder as a FINAL payload. request is the verified command it answers, for
	// a contract whose refusals depend on what was asked. An error is a defect of the codec; the Responder then sends
	// no FINAL for the delivery and terminates it.
	Refusal func(request core.VerifiedRequest, refusal Refusal) (*anypb.Any, error)
}

// Refusal is what the Responder tells a Codec to encode: a refusal made by the Responder, with one of the Reason
// constants, the safe message of the lifecycle and whether the effect of the command may have happened.
type Refusal struct {
	Reason  Reason
	Message string
	// EffectUnknown is true when the handler's Invoke was started (here or, for ReasonRedelivered, earlier in this
	// process) and what it did is not known. It is false for a refusal made before the effect.
	EffectUnknown bool
}

func (c *Codec) validate() error {
	switch {
	case c == nil:
		return nil
	case c.RequestTypeURL == "":
		return errors.New("responder: Codec.RequestTypeURL is required")
	case c.Refusal == nil:
		return errors.New("responder: Codec.Refusal is required")
	}
	return nil
}
