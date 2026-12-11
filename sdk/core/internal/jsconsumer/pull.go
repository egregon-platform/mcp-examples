package jsconsumer

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
)

// defaultAckWait is the AckWait JetStream applies to a consumer that did not set one; Info reports it, so it is a
// fallback for a server that reports none.
const defaultAckWait = 30 * time.Second

const infoTimeout = 10 * time.Second

// Pull is a continuous pull read of one consumer that never lets the NATS client drop a message it has received.
//
// The SDK's Messages() iterator receives into a channel of fixed size that also carries heartbeats and statuses; while
// the reader is busy that channel overflows and the client discards a message the server already counts as delivered
// ("nats: slow consumer, messages dropped"). Pull reads with Consume instead: its callback only appends the message to an
// in-process FIFO, so the client's own buffer is emptied as fast as messages arrive and Next takes them in delivery
// order. The FIFO is bounded by the consumer's MaxAckPending, because a message is delivered only within it.
//
// A message that waits in the FIFO is kept alive with InProgress every AckWait/3, so the broker does not redeliver
// it while the reader is busy. Once Next returns a message the caller owns it: Pull settles nothing else.
type Pull struct {
	consume   jetstream.ConsumeContext
	keepEvery time.Duration

	mu      sync.Mutex
	queue   []pulled
	ended   bool
	stopped bool
	wake    chan struct{}

	stopKeepalive     chan struct{}
	stopKeepaliveOnce sync.Once
}

type pulled struct {
	msg jetstream.Msg
	err error
}

func (h *Handle) Open(opts ...jetstream.PullMessagesOpt) (*Pull, error) {
	if err := h.usable(); err != nil {
		return nil, err
	}
	consumeOpts := make([]jetstream.PullConsumeOpt, 0, len(opts)+1)
	for _, opt := range opts {
		consumeOpt, ok := opt.(jetstream.PullConsumeOpt)
		if !ok {
			return nil, failure.New(failure.StageRead, failure.ClassConfig, ReasonInvalidPullOptions)
		}
		consumeOpts = append(consumeOpts, consumeOpt)
	}
	infoCtx, cancel := context.WithTimeout(context.Background(), infoTimeout)
	info, err := h.Info(infoCtx)
	cancel()
	if err != nil {
		return nil, err
	}
	ackWait := info.Config.AckWait
	if ackWait <= 0 {
		ackWait = defaultAckWait
	}
	p := &Pull{keepEvery: ackWait / 3, wake: make(chan struct{}, 1), stopKeepalive: make(chan struct{})}
	consumeOpts = append(consumeOpts, jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
		if endsTheSubscription(err) {
			p.push(pulled{err: err})
		}
	}))
	consume, err := h.current().Consume(func(msg jetstream.Msg) { p.push(pulled{msg: msg}) }, consumeOpts...)
	if err != nil {
		if errors.Is(err, jetstream.ErrInvalidOption) {
			return nil, failure.New(failure.StageRead, failure.ClassConfig, ReasonInvalidPullOptions)
		}
		return nil, failure.New(failure.StageRead, failure.ClassUnavailable, ReasonJetStreamFailure)
	}
	if consume == nil {
		return nil, failure.New(failure.StageRead, failure.ClassUnavailable, ReasonJetStreamFailure)
	}
	p.consume = consume
	go p.watchClosed()
	go p.keepalive()
	return p, nil
}

// endsTheSubscription tells the errors after which the SDK stops the subscription (a deleted consumer, a refused pull
// request, a closed connection) from the conditions it recovers from by itself (a missed heartbeat, a reconnect, a
// leadership change, an exceeded limit of waiting requests). Only the first kind is the reader's: the iterator of
// Messages did not report the second either, and a reader that ends on it would stop the service for nothing.
func endsTheSubscription(err error) bool {
	return errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrBadRequest) || errors.Is(err, jetstream.ErrConnectionClosed)
}

// push is the subscription callback. It never blocks and never discards a message. A run of the same SDK error is
// kept once: it reports a condition, not a message.
func (p *Pull) push(item pulled) {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	if item.err != nil && len(p.queue) > 0 {
		if last := p.queue[len(p.queue)-1]; last.err != nil && errors.Is(item.err, last.err) {
			p.mu.Unlock()
			return
		}
	}
	p.queue = append(p.queue, item)
	p.mu.Unlock()
	p.signal()
}

func (p *Pull) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *Pull) watchClosed() {
	<-p.consume.Closed()
	p.mu.Lock()
	p.ended = true
	p.mu.Unlock()
	p.signal()
}

// keepalive tells the broker every AckWait/3 that the messages still waiting in the FIFO are alive. A failed call is
// not reported: the message is then acknowledged by someone else or the connection is gone, and the read reports that.
func (p *Pull) keepalive() {
	ticker := time.NewTicker(p.keepEvery)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopKeepalive:
			return
		case <-ticker.C:
		}
		p.mu.Lock()
		waiting := make([]jetstream.Msg, 0, len(p.queue))
		for _, item := range p.queue {
			if item.msg != nil {
				waiting = append(waiting, item.msg)
			}
		}
		finished := p.ended && len(p.queue) == 0
		p.mu.Unlock()
		if finished {
			return
		}
		for _, msg := range waiting {
			_ = msg.InProgress()
		}
	}
}

// Next returns the next received message in delivery order. A canceled or expired ctx returns that context error
// itself (errors.Is works); a stopped reader, or a drained one whose FIFO is empty, is ClassClosed ReasonReaderClosed;
// an SDK error that ends the subscription (a deleted consumer, a refused pull request) is ClassUnavailable
// ReasonJetStreamFailure, except a closed connection, which is ClassClosed. A condition the SDK recovers from by
// itself (endsTheSubscription) is not reported. The caller owns the returned message; Next acknowledges nothing.
//
// A ctx that has already ended returns its error before the FIFO is read, so no message is taken for a caller that has
// stopped waiting.
func (p *Pull) Next(ctx context.Context) (jetstream.Msg, error) {
	if p == nil || p.consume == nil {
		return nil, failure.New(failure.StageRead, failure.ClassClosed, ReasonReaderClosed)
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.mu.Lock()
		if len(p.queue) > 0 {
			item := p.queue[0]
			p.queue[0] = pulled{}
			p.queue = p.queue[1:]
			more := len(p.queue) > 0
			p.mu.Unlock()
			if more {
				p.signal()
			}
			return item.deliver()
		}
		closed := p.ended || p.stopped
		p.mu.Unlock()
		if closed {
			return nil, failure.New(failure.StageRead, failure.ClassClosed, ReasonReaderClosed)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.wake:
		}
	}
}

func (i pulled) deliver() (jetstream.Msg, error) {
	switch {
	case i.err != nil && errors.Is(i.err, jetstream.ErrConnectionClosed):
		return nil, failure.Wrap(failure.StageRead, failure.ClassClosed, ReasonReaderClosed, i.err)
	case i.err != nil:
		return nil, failure.New(failure.StageRead, failure.ClassUnavailable, ReasonJetStreamFailure)
	case i.msg == nil:
		return nil, failure.New(failure.StageRead, failure.ClassUnavailable, ReasonJetStreamFailure)
	}
	return i.msg, nil
}

// Stop ends the subscription at once. Messages still in the FIFO are discarded without being acknowledged, so the
// broker redelivers them after AckWait. It acknowledges nothing, deletes no consumer and does not close the caller's
// connection.
func (p *Pull) Stop() {
	if p == nil || p.consume == nil {
		return
	}
	p.mu.Lock()
	p.stopped = true
	p.queue = nil
	p.mu.Unlock()
	p.stopKeepaliveOnce.Do(func() { close(p.stopKeepalive) })
	p.consume.Stop()
	p.signal()
}

func (p *Pull) Drain() {
	if p != nil && p.consume != nil {
		p.consume.Drain()
	}
}
