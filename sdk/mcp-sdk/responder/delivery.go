package responder

import (
	"context"
	"sync"
	"time"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"
	"google.golang.org/protobuf/types/known/anypb"
	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/zefir01/ai-platform/services/egregon/core"
)

// NumDelivered counts every delivery, so a NAK of a command that is merely not ready would spend its delivery limit. A command waiting
// for a condition that is expected to clear stays held with InProgress instead; it has no deadline of its own, because the command keeps
// the admission verdict on every delivery, and only the broker ends the wait by dropping the message (VerifiedRequest.HeldUntil).
func (r *Responder) handle(d core.CommandDelivery, intake *hold) {
	switch d.State() {
	case core.DeliveryRejected:
		r.log.Info("command rejected by admission", "reason", refusalReason(d.Refusal()))
		r.ackOnce("term", d.Handle().Term)
	case core.DeliveryUnavailable:
		r.holdUnverified(d, intake)
	case core.DeliveryRedeliveryLimit:
		request, _ := d.LimitedRequest()
		r.refuseWithDeliveryFailure(d.Handle(), request, messagingv1alpha1.DeliveryFailure_REDELIVERY_LIMIT,
			refusal(reasonRedeliveryLimit, "the delivery limit of the command is spent", false))
	case core.DeliveryExpired:
		request, _ := d.ExpiredRequest()
		r.refuseWithDeliveryFailure(d.Handle(), request, messagingv1alpha1.DeliveryFailure_EXPIRED,
			expiredOutcome())
	case core.DeliveryAdmitted:
		command, _ := d.Command()
		r.execute(d.Handle(), command, intake)
	default:
		r.log.Error("a delivery in no known state was ignored and not acknowledged", "state", uint8(d.State()))
	}
}

// holdUnverified keeps a delivery that Core could not verify (a verification source failed) held with InProgress and
// has Core verify the same delivery again with the backoff, until its verdict is no longer Unavailable
// or Core's HoldLimit passes. The verdict then takes the normal path. A NAK would spend the sender's delivery limit
// on a command that has had no effect; the delivery is the same one, so attempt and NumDelivered do not change.
//
// HoldLimit only bounds the wait: the broker's storage time of the delivery plus the max_age of the stream, the bound of
// every wait of a command. The grant was never verified, so no reply is possible (there is no trusted reply address)
// and nothing is admitted from it: a delivery still unverified at the limit, or one whose storage metadata is not
// readable, is terminated with no reply and no success acknowledgement.
func (r *Responder) holdUnverified(d core.CommandDelivery, intake *hold) {
	log := r.log
	if limit, bounded := d.HoldLimit(); bounded {
		log.Warn("command could not be verified; it is held and verified again", "reason", refusalReason(d.Refusal()), "hold_limit", limit)
	}
	stop := r.keepAlive(d.Handle())
	defer stop()
	backoff := Backoff(r.policy.MaxBackoff)
	again, end, err := d.AwaitVerdict(r.ctx, r.pool.now, backoff.Step)
	switch {
	case err != nil:
		log.Error("a delivery in Unavailable could not be verified again; terminated", "error", err.Error())
		r.ackOnce("term", again.Handle().Term)
	case end == core.VerdictUnbounded:
		log.Warn("command could not be verified and its storage time is not readable to bound the wait; terminated", "reason", refusalReason(again.Refusal()))
		r.ackOnce("term", again.Handle().Term)
	case end == core.VerdictLimitPassed:
		log.Warn("command stayed unverifiable until the hold limit; terminated without a reply", "reason", refusalReason(again.Refusal()))
		r.ackOnce("term", again.Handle().Term)
	case end == core.VerdictInterrupted:
		log.Info("command held for verification was interrupted by shutdown or unassignment; not acknowledged")
	default:
		stop()
		r.handle(again, intake)
	}
}

func refusalReason(err *core.Error) string {
	if err == nil {
		return ""
	}
	return string(err.Class) + "/" + err.Reason
}

const reasonRedeliveryLimit Reason = "redelivery_limit"

func (r *Responder) refuseWithDeliveryFailure(h core.AckHandle, request core.VerifiedRequest, reason messagingv1alpha1.DeliveryFailure_Reason, out Outcome) {
	if key := request.ID(); r.pool.started.holds(key) {
		// A worker of this process is still on this command and will answer it with its real outcome; a
		// DeliveryFailure from this copy would be the first FINAL and hide that outcome from the caller.
		r.log.Info("refused copy of a command this process holds was dropped", "call", request.ID(), "reason", reason.String())
		return
	}
	reply, ok := r.deliveryReplyOrNak(h, request)
	if !ok {
		return
	}
	stop := r.keepAlive(h)
	defer stop()
	r.conclude(h, stop, reply, request, out, deliveryFailurePayload(request, reason), "", false, terminateWhenPublished)
}

func deliveryFailurePayload(request core.VerifiedRequest, reason messagingv1alpha1.DeliveryFailure_Reason) *anypb.Any {
	payload, err := anypb.New(request.NewDeliveryFailure(reason))
	if err != nil {
		panic("responder: a DeliveryFailure cannot be encoded: " + err.Error())
	}
	return payload
}

// deliveryReplyOrNak opens the reply session of the delivery. Core refuses only a request it did not verify, which
// cannot come from its own delivery; if it does, nothing was done for the delivery and it is tried again.
func (r *Responder) deliveryReplyOrNak(h core.AckHandle, request core.VerifiedRequest) (*deliveryReply, bool) {
	reply, err := r.newDeliveryReply(request)
	if err != nil {
		r.log.Error("the reply session of a delivery could not be opened; it will be delivered again", "error", err.Error())
		r.ackOnce("nak", func() error { return h.NakWithDelay(r.policy.RetryDelay) })
		return nil, false
	}
	return reply, true
}

func (r *Responder) execute(h core.AckHandle, cmd core.Command, intake *hold) {
	request := cmd.Request()
	key, attempt := request.ID(), deliveryAttempt(h)
	state := r.pool.started.claim(key)
	if state == deliveryHeld || state == deliveryRunning {
		r.log.Info("duplicate copy of a command this process holds was dropped", "call", key)
		return
	}
	reply, ok := r.deliveryReplyOrNak(h, request)
	if !ok {
		r.pool.started.release(key, false)
		return
	}
	stop := r.keepAlive(h)
	defer stop()
	if r.recorded != nil && (attempt > 1 || state == deliveryUnconfirmed) {
		out, found, err := r.recorded(r.ctx, Request{responder: r, command: cmd, attempt: attempt})
		if err != nil {
			r.log.Error("the record of the answer to a delivered-again command could not be read; it will be delivered again", "call", key, "error", err.Error())
			stop()
			r.pool.started.release(key, false)
			r.ackOnce("nak", func() error { return h.NakWithDelay(r.policy.RetryDelay) })
			return
		}
		if found {
			out, payload := r.encodable(out, request)
			r.conclude(h, stop, reply, request, out, payload, key, true, doubleAckWhenPublished)
			return
		}
	}
	if state == deliveryUnconfirmed {
		out := refusal(ReasonRedelivered, "the command was already started in this process; its outcome is unknown and it is not run again", true)
		out, payload := r.encodable(out, request)
		r.conclude(h, stop, reply, request, out, payload, key, true, doubleAckWhenPublished)
		return
	}

	out, effect, end := r.runCommand(cmd, key, attempt, intake, reply)
	switch end {
	case endInterrupted:
		r.interrupted(stop, key)
		return
	case endBrokerReleased:
		r.brokerReleased(stop, key, request, "before its effect")
		return
	case endRedeliver:
		stop()
		r.pool.started.forget(key)
		r.ackOnce("nak", func() error { return h.NakWithDelay(r.policy.RetryDelay) })
		r.log.Info("the effect of a command asked for a redelivery; the delivery is negatively acknowledged", "call", key)
		return
	}
	out, payload := r.encodable(out, request)
	r.conclude(h, stop, reply, request, out, payload, key, effect, doubleAckWhenPublished)
}

func (r *Responder) interrupted(stopKeepAlive func(), key string) {
	stopKeepAlive()
	r.pool.started.release(key, false)
	r.log.Info("command interrupted by shutdown or unassignment; not acknowledged", "call", key)
}

func (r *Responder) brokerReleased(stopKeepAlive func(), key string, request core.VerifiedRequest, stage string) {
	stopKeepAlive()
	r.pool.started.release(key, false)
	r.log.Warn("the broker no longer holds the command; it is dropped "+stage, "call", request.ID(), "tool", request.Verb(),
		"held_until", request.HeldUntil())
}

func expiredOutcome() Outcome {
	return refusal(ReasonExpired, "the grant of the command had expired when the broker stored it", false)
}

func (r *Responder) pauseHeld(backoff *wait.Backoff, request core.VerifiedRequest) preEffectEnd {
	remaining := request.HeldUntil().Sub(r.pool.now())
	if remaining <= 0 {
		return endBrokerReleased
	}
	if sleepCtx(r.ctx, min(backoff.Step(), remaining)) != nil {
		return endInterrupted
	}
	if !request.BrokerHolds(r.pool.now()) {
		return endBrokerReleased
	}
	return endNone
}

func deliveryAttempt(h core.AckHandle) int {
	md, err := h.Metadata()
	if err != nil || md == nil {
		return 1
	}
	return int(md.NumDelivered)
}

// keepAlive sends the first InProgress before it returns, before the caller does anything else with the delivery.
func (r *Responder) keepAlive(h core.AckHandle) (stop func()) {
	ackWait := time.Duration(r.ackWait.Load())
	period := ackWait / 3
	switch {
	case ackWait == 0:
		period = 10 * time.Second
	case period < 250*time.Millisecond:
		period = 250 * time.Millisecond
	case period > 30*time.Second:
		period = 30 * time.Second
	}
	extend := func() {
		if err := h.InProgress(); err != nil {
			r.log.Debug("InProgress extension failed", "error", err.Error())
		}
	}
	extend()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(period)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				extend()
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(done) }); wg.Wait() }
}

type publishedAck uint8

const (
	doubleAckWhenPublished publishedAck = iota + 1
	terminateWhenPublished
)

// A publish with an unknown outcome is never a success: the same reply is published again (the stream deduplicates by its id) and the
// delivery is acknowledged as done only on a PubAck. Term after an effect is the terminal failure policy; the native MSG_TERMINATED
// advisory tells the caller there is no confirmed result.
func (r *Responder) conclude(h core.AckHandle, stopKeepAlive func(), reply *deliveryReply, request core.VerifiedRequest, out Outcome, payload *anypb.Any, key string, effect bool, onPublished publishedAck) {
	result := reply.publishFinal(payload, effect)
	backoff := Backoff(r.policy.MaxBackoff)
	for result.state == finalNotStored {
		switch r.pauseHeld(&backoff, request) {
		case endInterrupted:
			r.interrupted(stopKeepAlive, key)
			return
		case endBrokerReleased:
			r.brokerReleased(stopKeepAlive, key, request, "while its reply was being stored; the reply is not retried and the outcome of the effect is not confirmed")
			return
		}
		result = reply.publishFinal(payload, effect)
	}
	stopKeepAlive()
	acked := false
	switch result.state {
	case finalPublished:
		if onPublished == terminateWhenPublished {
			acked = r.ackOnce("term", h.Term)
			break
		}
		acked = r.ackOnce("double-ack", func() error {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), r.policy.AckTimeout)
			defer cancel()
			return h.DoubleAck(ctx)
		})
	default:
		r.log.Error("the reply of a command could not be confirmed stored; the delivery is terminated and nothing is run again",
			"call", request.ID(), "tool", request.Verb(), "publish_outcome", result.publish)
		acked = r.ackOnce("term", h.Term)
	}
	r.pool.started.release(key, acked)
	r.recordCall(request, out, result)
}

// ackOnce makes the single acknowledgement call of a delivery and reports whether it succeeded. A failed
// acknowledgement leaves the delivery to be redelivered by the broker; the started registry then keeps this process from
// running the effect again.
func (r *Responder) ackOnce(kind string, call func() error) bool {
	if err := call(); err != nil {
		r.log.Warn("acknowledgement failed", "ack", kind, "error", err.Error())
		return false
	}
	return true
}

// encodable returns the outcome and its payload; an outcome that does not satisfy the contract of the Responder is
// replaced by the refusal that says so. The effect may have happened, so it is a refusal with an unknown effect.
func (r *Responder) encodable(out Outcome, request core.VerifiedRequest) (Outcome, *anypb.Any) {
	payload, err := out.payload(r.codec, request)
	if err == nil {
		return out, payload
	}
	contract := "tool_call"
	if r.codec != nil {
		contract = "reply"
	}
	out = refusal(ReasonInvalidOutcome, "the controller produced an outcome that violates the "+contract+" contract: "+err.Error(), true)
	payload, err = out.payload(r.codec, request)
	if err != nil {
		panic("responder: a local refusal cannot be encoded: " + err.Error())
	}
	return out, payload
}
