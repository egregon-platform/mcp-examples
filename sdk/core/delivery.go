package core

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsconsumer"
)

// AckHandle is the manual acknowledgement handle of one delivered JetStream message. Core settles nothing itself: the one call it
// makes on a message is InProgress, while a received message waits for Next.
type AckHandle = jsconsumer.AckHandle

type DeliveryState uint8

const (
	DeliveryAdmitted DeliveryState = iota + 1
	// DeliveryExpired: the command is authentic but its start deadline passed.
	// Only the VerifiedRequest is available, so the service can answer the
	// signed sender; there is no executable Command.
	DeliveryExpired
	// DeliveryRedeliveryLimit: the command is authentic but this is delivery NumDelivered > max_deliveries. The handler must not run: the
	// service publishes a FINAL DeliveryFailure REDELIVERY_LIMIT and terminates the message. Checked before expiry.
	DeliveryRedeliveryLimit
	DeliveryRejected
	// DeliveryUnavailable: a required verification source failed, so there is neither admission nor a known denial. The service may
	// keep the delivery held (InProgress) and call Reverify for no longer than HoldLimit; it must not NAK it for waiting, because every
	// redelivery counts against the sender's max_deliveries.
	DeliveryUnavailable
)

const ReasonNotUnavailable = "reverify_not_unavailable"

type CommandDelivery struct {
	state   DeliveryState
	command Command
	request VerifiedRequest
	refusal *Error
	handle  AckHandle

	unavailable    *unavailableVerification
	holdLimit      time.Time
	holdLimitKnown bool
}

// unavailableVerification holds the stored message with its native delivery metadata, which is why a repeat is the same delivery
// (the same NumDelivered) and not a new one.
type unavailableVerification struct {
	reader *CommandReader
	msg    jetstream.Msg
}

// Reverify runs the full verification again on the stored message of this very delivery. It never acknowledges and does not count
// as a new delivery.
func (d CommandDelivery) Reverify(ctx context.Context) (CommandDelivery, error) {
	if d.state != DeliveryUnavailable || d.unavailable == nil {
		return CommandDelivery{}, failure.New(failure.StageRead, failure.ClassInvalid, ReasonNotUnavailable)
	}
	u := d.unavailable
	return u.reader.verify(ctx, u.msg), nil
}

// HoldLimit is the time the broker stored the delivery plus the max_age of the stream. A command is judged at the instant the
// broker stored it, so neither the grant's exp nor the time of receipt ends the wait. It limits waiting only: the grant was never
// verified, so nothing may be admitted, executed or answered from it. Without readable storage metadata it returns the zero time and false.
func (d CommandDelivery) HoldLimit() (time.Time, bool) {
	if d.state != DeliveryUnavailable || !d.holdLimitKnown {
		return time.Time{}, false
	}
	return d.holdLimit, true
}

type VerdictEnd uint8

const (
	VerdictReached VerdictEnd = iota + 1
	VerdictUnbounded
	VerdictLimitPassed
	// VerdictInterrupted: ctx ended while the delivery was held. The delivery is lost to this process and is left
	// unacknowledged.
	VerdictInterrupted
)

// AwaitVerdict repeats Reverify until the verdict is no longer Unavailable or HoldLimit passes. The caller keeps the delivery held
// with InProgress throughout: a NAK would spend the sender's max_deliveries on a command that had no effect. Terminal
// acknowledgements go through the returned delivery, the latest verification whose handle names the request, so that the
// termination advisory reaches the sender: an earlier verification may have named the request that a later one, failing at an
// earlier step, could not.
func (d CommandDelivery) AwaitVerdict(ctx context.Context, now func() time.Time, step func() time.Duration) (CommandDelivery, VerdictEnd, error) {
	if d.state != DeliveryUnavailable {
		return d, VerdictReached, nil
	}
	named, haveNamed := d, d.handle.NamesRequest()
	terminal := func(last CommandDelivery) CommandDelivery {
		if haveNamed {
			return named
		}
		return last
	}
	limit, bounded := d.HoldLimit()
	if !bounded {
		return d, VerdictUnbounded, nil
	}
	for {
		remaining := limit.Sub(now())
		if remaining <= 0 {
			return terminal(d), VerdictLimitPassed, nil
		}
		timer := time.NewTimer(min(step(), remaining))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return terminal(d), VerdictInterrupted, nil
		}
		again, err := d.Reverify(ctx)
		if err != nil {
			return terminal(d), 0, err
		}
		d = again
		if d.state != DeliveryUnavailable {
			return d, VerdictReached, nil
		}
		if d.handle.NamesRequest() {
			named, haveNamed = d, true
		}
	}
}

func (d CommandDelivery) State() DeliveryState { return d.state }

func (d CommandDelivery) Command() (Command, bool) {
	if d.state != DeliveryAdmitted {
		return Command{}, false
	}
	return d.command, true
}

func (d CommandDelivery) ExpiredRequest() (VerifiedRequest, bool) {
	if d.state != DeliveryExpired {
		return VerifiedRequest{}, false
	}
	return d.request, true
}

func (d CommandDelivery) LimitedRequest() (VerifiedRequest, bool) {
	if d.state != DeliveryRedeliveryLimit {
		return VerifiedRequest{}, false
	}
	return d.request, true
}

func (d CommandDelivery) Refusal() *Error { return d.refusal }

func (d CommandDelivery) Handle() AckHandle { return d.handle }

type ReplyState uint8

const (
	ReplyAccepted ReplyState = iota + 1
	ReplyRejected
	ReplyUnavailable
)

type ReplyDelivery struct {
	state   ReplyState
	reply   VerifiedReply
	refusal *Error
	handle  AckHandle

	expired *ExpiredReply

	uncorrelated *uncorrelatedVerification
}

type uncorrelatedVerification struct {
	reader *ReplyReader
	msg    jetstream.Msg
}

const ReasonUncorrelatedNotApplicable = "uncorrelated_not_applicable"

// VerifyUncorrelated is the owner's explicit decision to accept, without a KnownRequest, a correctly signed reply addressed to its
// live recipient. It runs on the same stored message whatever the correlated state is, and its result never depends on the
// correlated verdict or on the lookup. An owner that tracks a call must not treat a reply whose responder did not match the call's
// expectation as that call's result.
func (d ReplyDelivery) VerifyUncorrelated(ctx context.Context, cfg UncorrelatedConfig) (UncorrelatedReply, error) {
	if d.uncorrelated == nil {
		return UncorrelatedReply{}, failure.New(failure.StageReply, failure.ClassInvalid, ReasonUncorrelatedNotApplicable)
	}
	u := d.uncorrelated
	reply, err := u.reader.verifyUncorrelated(ctx, u.msg, cfg)
	if err != nil {
		refusal, _ := refusalOf(err)
		return UncorrelatedReply{}, refusal
	}
	return reply, nil
}

type ExpiredReply struct {
	ID        string
	InReplyTo string
	Final     bool
	Attempt   uint32
	Sequence  uint32
}

func (d ReplyDelivery) Expired() (ExpiredReply, bool) {
	if d.state != ReplyRejected || d.expired == nil {
		return ExpiredReply{}, false
	}
	return *d.expired, true
}

func (d ReplyDelivery) State() ReplyState { return d.state }

func (d ReplyDelivery) Reply() (VerifiedReply, bool) {
	if d.state != ReplyAccepted {
		return VerifiedReply{}, false
	}
	return d.reply, true
}

func (d ReplyDelivery) Refusal() *Error { return d.refusal }

func (d ReplyDelivery) Handle() AckHandle { return d.handle }

// refusalOf is the one mapping from an owner's error to a refusal. Only an
// authoritative negative verdict (ClassRejected) is a rejection; every other
// failure leaves no verdict and is unavailable.
func refusalOf(err error) (refusal *Error, rejected bool) {
	e, ok := failure.As(err)
	if !ok {
		return failure.New(failure.StageAdmit, failure.ClassProtocol, "unclassified_owner_error"), false
	}
	return e, e.Class == failure.ClassRejected
}

func refusedCommand(handle AckHandle, err error) CommandDelivery {
	refusal, rejected := refusalOf(err)
	state := DeliveryUnavailable
	if rejected {
		state = DeliveryRejected
	}
	return CommandDelivery{state: state, refusal: refusal, handle: handle.Refused(refusal)}
}

func refusedReply(handle AckHandle, err error) ReplyDelivery {
	refusal, rejected := refusalOf(err)
	state := ReplyUnavailable
	if rejected {
		state = ReplyRejected
	}
	return ReplyDelivery{state: state, refusal: refusal, handle: handle.Refused(refusal)}
}
