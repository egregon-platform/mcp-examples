package core

import (
	"context"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsconsumer"
)

// AdvisoryScope is what an advisory consumer reads: the captured native advisories of one Tenant, or of the whole
// instance. Core computes the filter (Subjects.AdvisoriesInTenant / Subjects.AllAdvisories); the caller never
// passes a subject. The zero AdvisoryScope is invalid.
type AdvisoryScope struct {
	tenantSlug string
	all        bool
}

func AdvisoriesOfTenant(tenantSlug string) AdvisoryScope {
	return AdvisoryScope{tenantSlug: tenantSlug}
}

func AdvisoriesOfInstance() AdvisoryScope { return AdvisoryScope{all: true} }

func (c *Client) advisoryFilter(s AdvisoryScope) (string, error) {
	subjects := c.mapper.Subjects()
	switch {
	case s.all:
		return subjects.AllAdvisories(), nil
	case s.tenantSlug != "":
		return subjects.AdvisoriesInTenant(s.tenantSlug)
	}
	return "", failure.New(failure.StageAddress, failure.ClassInvalid, addressing.ReasonInvalidScope)
}

type AdvisoryConsumer struct {
	handle *jsconsumer.Handle
}

// EnsureAdvisoryConsumer is EnsureConsumer for an advisory scope: the same owner marker, the same outcomes and the
// same rules (a consumer of another owner is ClassRejected ReasonConsumerOwnedByAnother, a consumer with another
// filter ClassRejected consumer_mismatch), with the filter Core computes from scope.
func (c *Client) EnsureAdvisoryConsumer(ctx context.Context, owner, key string, scope AdvisoryScope, cfg jetstream.ConsumerConfig) (*AdvisoryConsumer, EnsureOutcome, error) {
	filter, err := c.advisoryFilter(scope)
	if err != nil {
		return nil, "", err
	}
	handle, outcome, err := jsconsumer.Ensure(ctx, c.js, c.stream, filter, owner, key, cfg)
	if err != nil {
		return nil, "", err
	}
	return &AdvisoryConsumer{handle: handle}, outcome, nil
}

func (c *Client) BindAdvisoryConsumer(ctx context.Context, scope AdvisoryScope, durable string) (*AdvisoryConsumer, error) {
	filter, err := c.advisoryFilter(scope)
	if err != nil {
		return nil, err
	}
	handle, err := jsconsumer.Bind(ctx, c.js, c.stream, filter, durable)
	if err != nil {
		return nil, err
	}
	return &AdvisoryConsumer{handle: handle}, nil
}

func (a *AdvisoryConsumer) Info(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	return a.handle.Info(ctx)
}

func (a *AdvisoryConsumer) Delete(ctx context.Context) error { return a.handle.Delete(ctx) }

// AdvisoryReader is the continuous loss-free read of an advisory consumer: a message the client has received is
// returned by Next in delivery order, never dropped, and the owner acknowledges it itself. While a received message
// waits for Next, Core keeps it alive with InProgress; once Next returns it, it is the owner's.
type AdvisoryReader struct {
	pull *jsconsumer.Pull
}

// Messages starts reading the consumer. opts are the SDK pull options that also configure Consume (PullMaxMessages,
// PullExpiry, PullHeartbeat, ...); any other option is ClassConfig invalid_pull_options.
func (a *AdvisoryConsumer) Messages(opts ...jetstream.PullMessagesOpt) (*AdvisoryReader, error) {
	pull, err := a.handle.Messages(opts...)
	if err != nil {
		return nil, err
	}
	return &AdvisoryReader{pull: pull}, nil
}

// Next returns the next advisory message. A canceled or expired ctx returns that context error; a stopped reader (or a
// drained one with nothing left) is ClassClosed reader_closed; an SDK failure is ClassUnavailable.
func (r *AdvisoryReader) Next(ctx context.Context) (jetstream.Msg, error) { return r.pull.Next(ctx) }

// Stop ends reading; messages received but not yet returned are discarded unacknowledged and the broker redelivers them
// after AckWait.
func (r *AdvisoryReader) Stop() { r.pull.Stop() }

func (r *AdvisoryReader) Drain() { r.pull.Drain() }
