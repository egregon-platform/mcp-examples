// A publish is made again with the same bytes and Nats-Msg-Id until the broker confirms it: a NATS session that ends under a publish loses
// the request or its PubAck, and the stream stores a repeated message once.
package publish

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsport"
)

type Outcome uint8

const (
	OutcomeNotPublished Outcome = iota + 1
	OutcomePublished
	// OutcomeUnknown: whether the message is stored is not known. An attempt was made without a confirmation, or the
	// connection was being restored until the repeats ended and another publish of the same message may have stored it.
	OutcomeUnknown
)

type Result struct {
	Outcome Outcome
	// Duplicate is set only for OutcomePublished: the stream already held a message with this Nats-Msg-Id (inside its
	// deduplication window), so nothing new was stored. No stream number of the message is exposed: a request is
	// identified by its Envelope id.
	Duplicate bool
	Subject   string
	Attempts  int
}

const (
	ReasonInvalidConfig   = "invalid_publish_config"
	ReasonInvalidInput    = "invalid_publish_input"
	ReasonContextDone     = "context_done"
	ReasonBrokerRefused   = "broker_refused"
	ReasonNoAck           = "no_ack"
	ReasonPayloadTooLarge = "payload_too_large"
	ReasonSDKFailure      = "sdk_failure"
	ReasonRefusedRepeat   = "refused_repeat"
	ReasonNotConnected    = "not_connected"
)

// No confirmed publish of the bus took 4 s or longer in prod measurements; 5 s is also the SDK default that bounded every caller without a deadline before.
const attemptWait = 5 * time.Second

// repeatSpan bounds the repeats of one call from the call. A repeat after the duplicate window of the stream
// (the instance stream keeps 7h, infra/argo/egregon-nats-stream) is stored as a new message, and until does not keep
// inside it: an admission deadline follows spec.requestTTL of the recipient, which has no upper bound.
const repeatSpan = 10 * time.Minute

// The pause before a repeat doubles from firstPause to maxPause, so that an attempt that fails at once (the connection is
// closed, the reconnect buffer is full) does not spin while the connection is being restored.
const (
	firstPause = 250 * time.Millisecond
	maxPause   = 2 * time.Second
)

type Publisher struct {
	js     jsport.JetStream
	stream string
}

func New(js jsport.JetStream, stream string) (*Publisher, error) {
	if js == nil || stream == "" {
		return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidConfig)
	}
	return &Publisher{js: js, stream: stream}, nil
}

// until and repeatSpan bound the repeats only: the first attempt is made whenever ctx is live and the connection is up, also past until,
// unless the bound passed while the call waited for the connection; a zero until leaves the repeats to repeatSpan and ctx.
//
// While the connection is being restored nothing is written. If the repeats end before any attempt was made, the outcome is OutcomeUnknown,
// ClassUnknownOutcome ReasonNotConnected: this call wrote nothing, but another publish of the same message may have stored it.
//
// The SDK's own publish retries repeat only on "no responders" and are switched off (WithRetryAttempts(0)), so a lost request or PubAck is repeated here.
// Inside the stream's duplicate window a repeat is acknowledged with PubAck.Duplicate, so Duplicate is also true when an earlier attempt of this call
// stored the message and its PubAck was lost.
//
// Only a first attempt made without a preceding wait for the connection can prove that nothing was stored (APIError or ErrNoStreamResponse;
// nats.ErrMaxPayload is refused locally). After an attempt without a known outcome no answer proves it: ErrNoStreamResponse is made again,
// any other refusal ends the call with OutcomeUnknown, ClassUnknownOutcome ReasonRefusedRepeat.
func (p *Publisher) Publish(ctx context.Context, subject string, wire []byte, msgID string, until time.Time) (Result, error) {
	if p == nil || p.js == nil || subject == "" || len(wire) == 0 || msgID == "" {
		return Result{Outcome: OutcomeNotPublished}, failure.New(failure.StagePublish, failure.ClassInvalid, ReasonInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return Result{Outcome: OutcomeNotPublished}, failure.Wrap(failure.StagePublish, failure.ClassUnavailable, ReasonContextDone, err)
	}
	res := Result{Subject: subject}
	stop := time.Now().Add(repeatSpan)
	if !until.IsZero() && until.Before(stop) {
		stop = until
	}
	pause := firstPause
	var unknown error
	waited := false
	for {
		checked := time.Now()
		if p.restoring() {
			waited = true
			if repeatable(ctx, stop, &pause) {
				continue
			}
			return notWritten(ctx, res, unknown)
		}
		// Reading the status waits while the SDK holds the connection to dial and handshake; a session that is back
		// only after the bound gets no first attempt, which would be written past until.
		if res.Attempts == 0 && (waited || checked.Before(stop)) && !time.Now().Before(stop) {
			return notWritten(ctx, res, unknown)
		}
		res.Attempts++
		fresh := res.Attempts == 1 && !waited
		bound := stop
		if fresh {
			bound = time.Time{}
		}
		ack, err := p.attempt(ctx, subject, wire, msgID, bound)
		switch {
		case err == nil && ack != nil && ack.Stream == p.stream:
			res.Outcome, res.Duplicate = OutcomePublished, ack.Duplicate
			return res, nil
		case fresh && refusedByBroker(err):
			res.Outcome = OutcomeNotPublished
			return res, failure.Wrap(failure.StagePublish, failure.ClassRejected, ReasonBrokerRefused, err)
		case fresh && errors.Is(err, nats.ErrMaxPayload):
			res.Outcome = OutcomeNotPublished
			return res, failure.Wrap(failure.StagePublish, failure.ClassInvalid, ReasonPayloadTooLarge, err)
		}
		res.Outcome = OutcomeUnknown
		switch {
		case err == nil:
			unknown = failure.New(failure.StagePublish, failure.ClassUnknownOutcome, ReasonNoAck)
		case errors.Is(err, jetstream.ErrNoStreamResponse):
			unknown = failure.Wrap(failure.StagePublish, failure.ClassUnknownOutcome, ReasonSDKFailure, err)
		case refusedByBroker(err) || errors.Is(err, nats.ErrMaxPayload):
			return res, failure.Wrap(failure.StagePublish, failure.ClassUnknownOutcome, ReasonRefusedRepeat, err)
		default:
			unknown = failure.Wrap(failure.StagePublish, failure.ClassUnknownOutcome, ReasonSDKFailure, err)
		}
		if !repeatable(ctx, stop, &pause) {
			return res, unknown
		}
	}
}

func notWritten(ctx context.Context, res Result, unknown error) (Result, error) {
	res.Outcome = OutcomeUnknown
	if res.Attempts > 0 {
		return res, unknown
	}
	if err := ctx.Err(); err != nil {
		return res, failure.Wrap(failure.StagePublish, failure.ClassUnknownOutcome, ReasonNotConnected, err)
	}
	return res, failure.New(failure.StagePublish, failure.ClassUnknownOutcome, ReasonNotConnected)
}

func repeatable(ctx context.Context, stop time.Time, pause *time.Duration) bool {
	remaining := time.Until(stop)
	if remaining <= 0 || !sleep(ctx, min(*pause, remaining)) || !time.Now().Before(stop) {
		return false
	}
	*pause = min(2**pause, maxPause)
	return true
}

// The SDK keeps a publish in its reconnect buffer while the connection is being re-established and writes it to the new session whenever that comes,
// also after until: a reply stored after its token expired is refused by its reader, and while the stream keeps its Nats-Msg-Id every repeat of it
// is a Duplicate, so a FINAL is lost to its reader. Nothing is written while the status reads so. A session that is lost between this read
// and the SDK's write still buffers that one write.
func (p *Publisher) restoring() bool {
	conn := p.js.Conn()
	return conn != nil && conn.Status() == nats.RECONNECTING
}

func (p *Publisher) attempt(ctx context.Context, subject string, wire []byte, msgID string, bound time.Time) (*jetstream.PubAck, error) {
	deadline := time.Now().Add(attemptWait)
	if !bound.IsZero() && bound.Before(deadline) {
		deadline = bound
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	return p.js.Publish(ctx, subject, wire, jetstream.WithRetryAttempts(0), jetstream.WithExpectStream(p.stream), jetstream.WithMsgID(msgID))
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// refusedByBroker is true for the two answers that prove nothing was stored: an
// API error returned by JetStream in the PubAck response, and no stream
// responding to the subject.
func refusedByBroker(err error) bool {
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) || errors.Is(err, jetstream.ErrNoStreamResponse)
}

func (p *Publisher) MaxPayload() (int64, error) {
	conn := p.js.Conn()
	if conn == nil {
		return 0, failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidConfig)
	}
	return conn.MaxPayload(), nil
}

func (p *Publisher) WireSize(msgID string, data []byte) (size int, max int64, err error) {
	conn := p.js.Conn()
	if conn == nil {
		return 0, 0, failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidConfig)
	}
	msg := &nats.Msg{Header: nats.Header{}, Data: data}
	msg.Header.Set(jetstream.MsgIDHeader, msgID)
	msg.Header.Set(jetstream.ExpectedStreamHeader, p.stream)
	return msg.Size(), conn.MaxPayload(), nil
}
