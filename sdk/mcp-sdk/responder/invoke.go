package responder

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/zefir01/ai-platform/services/egregon/core"
)

// handlerGrace is how long a handler whose context ended may still return its own Outcome before the Responder stops
// waiting.
const handlerGrace = 2 * time.Second

type preEffectEnd uint8

const (
	endNone preEffectEnd = iota
	// endInterrupted: shutdown or unassignment ended the work; the delivery is neither answered nor acknowledged.
	endInterrupted
	// endBrokerReleased: the broker no longer holds the command (core.VerifiedRequest.HeldUntil); nothing is executed
	// and the delivery is neither answered nor acknowledged: no delivery of it can come any more.
	endBrokerReleased
	// endRedeliver: Invoke asked for the command to be delivered again (ErrRedeliver); the delivery is negatively
	// acknowledged with Policy.RetryDelay and nothing is answered.
	endRedeliver
)

func (r *Responder) runCommand(cmd core.Command, key string, attempt int, intake *hold, reply *deliveryReply) (out Outcome, effect bool, end preEffectEnd) {
	if end := r.takeSlot(cmd.Request()); end != endNone {
		return Outcome{}, false, end
	}
	slot := newHold(func() { <-r.pool.slots })
	defer slot.release()

	decision := r.handler.Prepare(r.ctx, Request{responder: r, command: cmd, attempt: attempt, progress: NewProgress(reply.progress)})
	switch decision.kind {
	case decisionInterrupted:
		return Outcome{}, false, endInterrupted
	case decisionBrokerReleased:
		return Outcome{}, false, endBrokerReleased
	case decisionRefuse:
		return decision.refusal, false, endNone
	case decisionProceed:
		if decision.invoke == nil {
			return refusal(ReasonInvalidOutcome, "the handler decided to proceed without an effect to run", false), false, endNone
		}
	default:
		return refusal(ReasonInvalidOutcome, "the handler returned no decision for the command", false), false, endNone
	}
	r.pool.started.markRunning(key)
	out, end = r.invoke(cmd.Request().Verb(), decision.invoke, decision.releasable, slot, intake)
	return out, true, end
}

// takeSlot waits for an execution slot while the delivery is held. The command was admitted by the broker's storage
// time, so the wait has no deadline of its own except the one the broker sets: a held delivery is kept alive until a
// slot frees, the Responder stops, or the broker drops the command (request.HeldUntil).
func (r *Responder) takeSlot(request core.VerifiedRequest) preEffectEnd {
	remaining := request.HeldUntil().Sub(r.pool.now())
	if remaining <= 0 {
		return endBrokerReleased
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case r.pool.slots <- struct{}{}:
		if !request.BrokerHolds(r.pool.now()) {
			// The slot came free after the broker dropped the command (the caller's clock may run ahead of the timer).
			<-r.pool.slots
			return endBrokerReleased
		}
		return endNone
	case <-r.ctx.Done():
		return endInterrupted
	case <-timer.C:
		return endBrokerReleased
	}
}

type invokeResult struct {
	outcome Outcome
	err     error
}

// invoke calls the effect once. The goroutine that runs the handler owns a share of the execution slot and of the
// intake bound until the user code has returned, and is counted by the Responder's lifecycle: a handler that ignores
// its context after the timeout reply keeps both bounds and makes shutdown incomplete.
func (r *Responder) invoke(tool string, run Invoke, releasable bool, slot, intake *hold) (Outcome, preEffectEnd) {
	ctx, cancel := context.WithTimeout(r.work, r.policy.InvokeTimeout)
	defer cancel()
	released := func() bool { return releasable && r.ctx.Err() != nil }
	if releasable {
		defer context.AfterFunc(r.ctx, cancel)()
	}
	results := make(chan invokeResult, 1)
	slot.share()
	intake.share()
	r.handlers.Add(1)
	go func() {
		defer r.handlers.Done()
		defer intake.release()
		defer slot.release()
		results <- callHandler(ctx, run)
	}()

	var result invokeResult
	select {
	case result = <-results:
	case <-ctx.Done():
		timer := time.NewTimer(handlerGrace)
		defer timer.Stop()
		select {
		case result = <-results:
		case <-timer.C:
			if r.work.Err() != nil || released() {
				return Outcome{}, endInterrupted
			}
			r.log.Warn("Invoke ignored its context and is still running", "tool", tool)
			return refusal(ReasonHandlerTimeout, "the tool did not finish within the invoke timeout; its effect is unknown", true), endNone
		}
	}
	if result.err != nil {
		if r.work.Err() != nil || released() {
			return Outcome{}, endInterrupted
		}
		if errors.Is(result.err, ErrRedeliver) {
			return Outcome{}, endRedeliver
		}
		r.log.Warn("Invoke returned an error; its text is not logged", "tool", tool, "error_type", fmt.Sprintf("%T", result.err))
		return refusal(ReasonHandlerFailed, "the controller failed to produce an outcome; the effect of the tool is unknown", true), endNone
	}
	return result.outcome, endNone
}

func callHandler(ctx context.Context, run Invoke) (result invokeResult) {
	defer func() {
		if r := recover(); r != nil {
			result = invokeResult{err: fmt.Errorf("Invoke panicked: %v", r)}
		}
	}()
	result.outcome, result.err = run(ctx)
	return result
}
