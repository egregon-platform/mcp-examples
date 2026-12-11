package jsconsumer

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsport"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/termreason"
)

const (
	ReasonInvalidConsumerConfig = "invalid_consumer_config"
	ReasonInvalidPullOptions    = "invalid_pull_options"
	ReasonConsumerMismatch      = "consumer_mismatch"
	ReasonConsumerNotFound      = "consumer_not_found"
	ReasonConsumerExistsDiffers = "consumer_exists_differs"
	ReasonJetStreamFailure      = "jetstream_failure"
	ReasonReaderClosed          = "reader_closed"
	ReasonAckFailure            = "ack_failure"
	ReasonNoMessage             = "no_message"
)

type Handle struct {
	js      jsport.JetStream
	stream  string
	durable string
	filter  string

	mu       sync.RWMutex
	consumer jetstream.Consumer
}

// Create is an explicit create (never create-or-update; the SDK's behaviour for an
// identical existing consumer applies). cfg.Durable must be set, cfg.FilterSubject,
// cfg.FilterSubjects, cfg.DeliverSubject and cfg.DeliverGroup must be empty; the
// filter is set from filter. All other fields are the owner's policy and are passed
// through unchanged.
//
// cfg.Name, if set, must equal cfg.Durable: the durable name is the consumer's
// only identity for Bind, Update and Delete. A different existing consumer under
// that name is ClassRejected ReasonConsumerExistsDiffers.
func Create(ctx context.Context, js jsport.JetStream, stream, filter string, cfg jetstream.ConsumerConfig) (*Handle, error) {
	if js == nil || stream == "" || filter == "" {
		return nil, failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	if err := checkOwnerConfig(cfg); err != nil {
		return nil, err
	}
	// MaxDeliver is Core's, not the service's: the limit of deliveries of a command is the sender's max_deliveries,
	// which Core enforces on every delivery, so a consumer never ends a delivery on its own. A service that asks for
	// another value is wrong, not corrected.
	if cfg.MaxDeliver != 0 && cfg.MaxDeliver != -1 {
		return nil, failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	cfg.MaxDeliver = -1
	cfg.FilterSubject = filter
	consumer, err := js.CreateConsumer(ctx, stream, cfg)
	if err != nil {
		if errors.Is(err, jetstream.ErrConsumerExists) || errors.Is(err, jetstream.ErrConsumerNameAlreadyInUse) {
			return nil, failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerExistsDiffers)
		}
		return nil, sdkFailure(ctx, err)
	}
	if consumer == nil {
		return nil, failure.New(failure.StageConsumer, failure.ClassUnavailable, ReasonJetStreamFailure)
	}
	return &Handle{js: js, stream: stream, durable: cfg.Durable, filter: filter, consumer: consumer}, nil
}

func Bind(ctx context.Context, js jsport.JetStream, stream, filter, durable string) (*Handle, error) {
	if js == nil || stream == "" || filter == "" || durable == "" {
		return nil, failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	h := &Handle{js: js, stream: stream, durable: durable, filter: filter}
	consumer, err := h.verifyExisting(ctx)
	if err != nil {
		return nil, err
	}
	h.consumer = consumer
	return h, nil
}

// Update is the owner's explicit policy change. It first checks the existing
// consumer as Bind does, requires cfg.Durable to equal the handle's durable and
// the same empty-filter rules as Create, then calls UpdateConsumer with the
// handle's filter. Scope and identity cannot change. No compare-and-swap is
// promised against a concurrent owner.
func (h *Handle) Update(ctx context.Context, cfg jetstream.ConsumerConfig) error {
	if err := h.usable(); err != nil {
		return err
	}
	if err := checkOwnerConfig(cfg); err != nil {
		return err
	}
	if cfg.Durable != h.durable {
		return failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	if _, err := h.verifyExisting(ctx); err != nil {
		return err
	}
	cfg.FilterSubject = h.filter
	updated, err := h.js.UpdateConsumer(ctx, h.stream, cfg)
	if err != nil {
		if notFound(err) {
			return failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerNotFound)
		}
		return sdkFailure(ctx, err)
	}
	if updated != nil {
		h.mu.Lock()
		h.consumer = updated
		h.mu.Unlock()
	}
	return nil
}

func (h *Handle) Delete(ctx context.Context) error {
	if err := h.usable(); err != nil {
		return err
	}
	if err := h.js.DeleteConsumer(ctx, h.stream, h.durable); err != nil {
		if notFound(err) {
			return failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerNotFound)
		}
		return sdkFailure(ctx, err)
	}
	return nil
}

func (h *Handle) Info(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	if err := h.usable(); err != nil {
		return nil, err
	}
	info, err := h.current().Info(ctx)
	if err != nil {
		if notFound(err) {
			return nil, failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerNotFound)
		}
		return nil, sdkFailure(ctx, err)
	}
	if info == nil {
		return nil, failure.New(failure.StageConsumer, failure.ClassUnavailable, ReasonJetStreamFailure)
	}
	return info, nil
}

func (h *Handle) verifyExisting(ctx context.Context) (jetstream.Consumer, error) {
	consumer, err := h.js.Consumer(ctx, h.stream, h.durable)
	if err != nil {
		switch {
		case notFound(err):
			return nil, failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerNotFound)
		case errors.Is(err, jetstream.ErrNotPullConsumer):
			return nil, failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerMismatch)
		}
		return nil, sdkFailure(ctx, err)
	}
	if consumer == nil {
		return nil, failure.New(failure.StageConsumer, failure.ClassUnavailable, ReasonJetStreamFailure)
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		if notFound(err) {
			return nil, failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerNotFound)
		}
		return nil, sdkFailure(ctx, err)
	}
	if info == nil {
		return nil, failure.New(failure.StageConsumer, failure.ClassUnavailable, ReasonJetStreamFailure)
	}
	cfg := info.Config
	matches := info.Stream == h.stream &&
		cfg.Durable == h.durable &&
		cfg.FilterSubject == h.filter && len(cfg.FilterSubjects) == 0 &&
		cfg.DeliverSubject == "" && cfg.DeliverGroup == ""
	if !matches {
		return nil, failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerMismatch)
	}
	return consumer, nil
}

func (h *Handle) Durable() string { return h.durable }

func (h *Handle) usable() error {
	if h == nil || h.js == nil || h.durable == "" {
		return failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	return nil
}

func (h *Handle) current() jetstream.Consumer {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.consumer
}

func checkOwnerConfig(cfg jetstream.ConsumerConfig) error {
	switch {
	case cfg.Durable == "",
		cfg.Name != "" && cfg.Name != cfg.Durable,
		cfg.FilterSubject != "", len(cfg.FilterSubjects) != 0,
		cfg.DeliverSubject != "", cfg.DeliverGroup != "":
		return failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	return nil
}

func notFound(err error) bool {
	return errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrConsumerDoesNotExist)
}

// sdkFailure is the one mapping of an SDK error that has no meaning of its own
// to core. Names the SDK refuses before any request are the caller's input
// (consumer, subject) or the process configuration (stream). Everything else
// is unavailable and its cause is not exposed, except the context error of a
// context that has ended, so that errors.Is(err, context.Canceled) works.
func sdkFailure(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, jetstream.ErrInvalidConsumerName), errors.Is(err, jetstream.ErrInvalidSubject):
		return failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	case errors.Is(err, jetstream.ErrInvalidStreamName):
		return failure.New(failure.StageConsumer, failure.ClassConfig, ReasonInvalidConsumerConfig)
	}
	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
		return failure.Wrap(failure.StageConsumer, failure.ClassUnavailable, ReasonJetStreamFailure, ctxErr)
	}
	return failure.New(failure.StageConsumer, failure.ClassUnavailable, ReasonJetStreamFailure)
}

// AckHandle is the manual acknowledgement handle of one delivered message. Each
// method makes exactly one SDK call on that message; core never calls them itself.
// The zero AckHandle holds no message: every method returns ClassInvalid
// ReasonNoMessage and calls nothing.
type AckHandle struct {
	msg jetstream.Msg
	// requestID is the Envelope id of the message when it decoded; refusal is why Core refused it. Term writes
	// both into the termination reason.
	requestID string
	recipient termreason.Recipient
	refusal   *failure.Error
}

func NewAckHandle(msg jetstream.Msg) AckHandle { return AckHandle{msg: msg} }

func (a AckHandle) ForRequest(requestID string, recipient termreason.Recipient) AckHandle {
	a.requestID = requestID
	a.recipient = recipient
	return a
}

func (a AckHandle) NamesRequest() bool { return a.requestID != "" }

func (a AckHandle) Refused(refusal *failure.Error) AckHandle {
	a.refusal = refusal
	return a
}

func (a AckHandle) Ack() error {
	if a.msg == nil {
		return noMessage()
	}
	return ackFailure(a.msg.Ack())
}

func (a AckHandle) DoubleAck(ctx context.Context) error {
	if a.msg == nil {
		return noMessage()
	}
	return ackFailure(a.msg.DoubleAck(ctx))
}

func (a AckHandle) InProgress() error {
	if a.msg == nil {
		return noMessage()
	}
	return ackFailure(a.msg.InProgress())
}

func (a AckHandle) Nak() error {
	if a.msg == nil {
		return noMessage()
	}
	return ackFailure(a.msg.Nak())
}

func (a AckHandle) NakWithDelay(delay time.Duration) error {
	if a.msg == nil {
		return noMessage()
	}
	return ackFailure(a.msg.NakWithDelay(delay))
}

const reasonTerminatedByReceiver = "terminated_by_receiver"

// Term terminates the message. The reason JetStream stores in the MSG_TERMINATED advisory is written here, by Core:
// the Envelope id of the message when it decoded and the cause, which is Core's refusal of the message, or
// "terminated_by_receiver" when Core admitted it and the receiver ended it.
func (a AckHandle) Term() error {
	cause := a.refusal
	if cause == nil {
		cause = failure.New(failure.StageAdmit, failure.ClassRejected, reasonTerminatedByReceiver)
	}
	return a.TermBecause(cause)
}

// TermBecause terminates the message for cause, a Core error. The reason JetStream stores is written by Core from the
// Envelope id of the message and the stage, class and reason of cause, never from its detail.
func (a AckHandle) TermBecause(cause *failure.Error) error {
	if a.msg == nil {
		return noMessage()
	}
	reason := termreason.Format(termreason.Reason{
		RequestID: a.requestID,
		Recipient: a.recipient,
		Cause:     termreason.Cause{Stage: string(cause.Stage), Class: string(cause.Class), Reason: cause.Reason},
	})
	return ackFailure(a.msg.TermWithReason(reason))
}

func (a AckHandle) Metadata() (*jetstream.MsgMetadata, error) {
	if a.msg == nil {
		return nil, noMessage()
	}
	metadata, err := a.msg.Metadata()
	if err != nil {
		return nil, failure.Wrap(failure.StageConsumer, failure.ClassUnavailable, ReasonAckFailure, err)
	}
	return metadata, nil
}

// ackFailure wraps an SDK acknowledgement error; the cause stays reachable, so a
// caller can tell jetstream.ErrMsgAlreadyAckd from a lost connection.
func ackFailure(err error) error {
	if err == nil {
		return nil
	}
	return failure.Wrap(failure.StageConsumer, failure.ClassUnavailable, ReasonAckFailure, err)
}

func noMessage() error {
	return failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonNoMessage)
}

func (h *Handle) Messages(opts ...jetstream.PullMessagesOpt) (*Pull, error) { return h.Open(opts...) }
