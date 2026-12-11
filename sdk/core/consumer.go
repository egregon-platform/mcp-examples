package core

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsconsumer"
)

type Consumer struct {
	client *Client
	scope  addressing.Scope
	handle *jsconsumer.Handle
}

// CreateConsumer is an explicit create, never create-or-update (the SDK's
// treatment of an identical existing consumer applies). cfg.Durable must be
// set; FilterSubject, FilterSubjects, DeliverSubject and DeliverGroup must be
// empty. MaxDeliver is Core's: the consumer is created with -1 (a service asks for
// nothing else; any other value is ClassInvalid), because the limit of deliveries of a
// command is the sender's max_deliveries, which Core enforces. Every other setting
// (ack policy, AckWait, parallelism, ...) is the service's policy and is passed through
// unchanged.
func (c *Client) CreateConsumer(ctx context.Context, scope ResourceScope, cfg jetstream.ConsumerConfig) (*Consumer, error) {
	filter, err := c.mapper.FilterSubject(ctx, scope.scope)
	if err != nil {
		return nil, err
	}
	handle, err := jsconsumer.Create(ctx, c.js, c.stream, filter, cfg)
	if err != nil {
		return nil, err
	}
	return &Consumer{client: c, scope: scope.scope, handle: handle}, nil
}

func (c *Client) BindConsumer(ctx context.Context, scope ResourceScope, durable string) (*Consumer, error) {
	filter, err := c.mapper.FilterSubject(ctx, scope.scope)
	if err != nil {
		return nil, err
	}
	handle, err := jsconsumer.Bind(ctx, c.js, c.stream, filter, durable)
	if err != nil {
		return nil, err
	}
	return &Consumer{client: c, scope: scope.scope, handle: handle}, nil
}

// UpdatePolicy is the owner's explicit policy change. Scope and identity cannot
// change, and no compare-and-swap against a concurrent owner is provided.
func (c *Consumer) UpdatePolicy(ctx context.Context, cfg jetstream.ConsumerConfig) error {
	return c.handle.Update(ctx, cfg)
}

func (c *Consumer) Delete(ctx context.Context) error { return c.handle.Delete(ctx) }

func (c *Consumer) Info(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	return c.handle.Info(ctx)
}

const (
	ConsumerOwnerMetadata = jsconsumer.MetadataOwner
	ConsumerKeyMetadata   = jsconsumer.MetadataKey
)

// ConsumerSweepGrace is how old a consumer must be before SweepConsumers may delete it. Another replica creates a
// consumer first and makes its primary addressable afterwards; the grace period keeps a sweep that works from a
// view taken before that from deleting the consumer. It is far above any clock difference between this process
// and the broker (the age is this process's now minus the broker's creation time) and above the lag of a
// cache or watch behind its source, and it only delays the removal of an orphan, which costs nothing.
const ConsumerSweepGrace = 5 * time.Minute

type EnsureOutcome = jsconsumer.Outcome

const (
	EnsureCreated              = jsconsumer.OutcomeCreated
	EnsureAdopted              = jsconsumer.OutcomeAdopted
	EnsureRepaired             = jsconsumer.OutcomeRepaired
	EnsureRecreated            = jsconsumer.OutcomeRecreated
	EnsureUnchanged            = jsconsumer.OutcomeUnchanged
	EnsureDivergentNotRepaired = jsconsumer.OutcomeDivergentNotRepaired
)

const ReasonConsumerOwnedByAnother = jsconsumer.ReasonConsumerOwnedByAnother

// EnsureConsumer brings the durable consumer cfg.Durable to the state the caller describes, whatever state it was
// left in, and marks it as owned by owner (a service identity) for key (an opaque string naming the primary it
// serves: a resource UID, or a constant for a fixed consumer). cfg follows the rules of CreateConsumer (the filter
// is the scope's, MaxDeliver is Core's -1). The result depends only on the consumer on the server, not on events
// seen earlier, so it is the call for a start-up revision as well as for a reconcile.
//
//   - absent: created (EnsureCreated).
//   - present with a filter other than the scope's, another stream, several filters or push mode: a different
//     resource under that name; ClassRejected ReasonConsumerMismatch.
//   - marked with another owner: ClassRejected ReasonConsumerOwnedByAnother; it is never taken over.
//   - without a marker: adopted, the marker is written (EnsureAdopted).
//   - differing in a field NATS can update in place (AckWait, MaxAckPending, MaxDeliver, BackOff, InactiveThreshold,
//     Replicas, ..., the marker key): updated in place (EnsureRepaired).
//   - differing in a field NATS cannot update (DeliverPolicy, AckPolicy, ReplayPolicy, OptStartSeq, OptStartTime,
//     MaxWaiting, MemoryStorage): when it has no pending and no unacknowledged message it is deleted and created
//     again (EnsureRecreated); otherwise it is returned as it is (EnsureDivergentNotRepaired), the caller serves
//     it, it drains, and the next EnsureConsumer repairs it.
//
// Only the fields the caller set (non-zero) and the fields Core owns (MaxDeliver, filter, marker) are compared;
// a field left zero is whatever NATS made of it and is never a divergence. DeliverPolicy, AckPolicy and
// ReplayPolicy are the exception: their zero value is a real value (all, explicit, instant) the SDK always sends.
// A recreated consumer starts from cfg.DeliverPolicy over what the stream still holds.
func (c *Client) EnsureConsumer(ctx context.Context, owner, key string, scope ResourceScope, cfg jetstream.ConsumerConfig) (*Consumer, EnsureOutcome, error) {
	filter, err := c.mapper.FilterSubject(ctx, scope.scope)
	if err != nil {
		return nil, "", err
	}
	handle, outcome, err := jsconsumer.Ensure(ctx, c.js, c.stream, filter, owner, key, cfg)
	if err != nil {
		return nil, "", err
	}
	return &Consumer{client: c, scope: scope.scope, handle: handle}, outcome, nil
}

type SweepReport = jsconsumer.SweepReport

type SweepSkip = jsconsumer.SweepSkip

// SweepConsumers removes the orphans of owner: it lists the consumers of the instance stream and considers only
// those whose marker names owner. It deletes one only when wanted(key) answers false and the consumer was
// created more than ConsumerSweepGrace ago. Consumers without a marker or with another owner's are never touched.
// A wanted error leaves that consumer alone and is reported in SweepReport.Skipped.
//
// wanted must answer from an authoritative read (the API server or the database, not a cache or an informer): a
// "no" from a stale view deletes a consumer that is still needed. Only a consumer older than the grace period is
// asked about, but a stale view older than the grace period is not protected by it.
func (c *Client) SweepConsumers(ctx context.Context, owner string, wanted func(ctx context.Context, key string) (bool, error)) (SweepReport, error) {
	return jsconsumer.Sweep(ctx, c.js, c.stream, owner, ConsumerSweepGrace, c.now(), wanted)
}

type OwnedConsumer = jsconsumer.OwnedConsumer

// OwnedConsumers lists the consumers of the instance stream whose marker names owner, as the broker reports them
// now. It applies no grace period and deletes nothing: the owner judges (a handoff fence, an immediate release),
// SweepConsumers is the delayed removal of orphans. A listing that fails, even part-way, is an error, never a
// shorter list. Consumers without a marker or with another owner's are not returned.
func (c *Client) OwnedConsumers(ctx context.Context, owner string) ([]OwnedConsumer, error) {
	return jsconsumer.Owned(ctx, c.js, c.stream, owner)
}
