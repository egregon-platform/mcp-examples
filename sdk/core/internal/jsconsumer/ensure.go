package jsconsumer

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsport"
)

const (
	MetadataOwner = "egregon.consumer-owner"
	// MetadataKey is an opaque string the owner chose: it names the primary the consumer serves (a resource UID,
	// or a constant for a fixed consumer). Core never interprets it.
	MetadataKey = "egregon.consumer-key"
)

const ReasonConsumerOwnedByAnother = "consumer_owned_by_another"

type Outcome string

const (
	OutcomeCreated   Outcome = "created"
	OutcomeAdopted   Outcome = "adopted"
	OutcomeRepaired  Outcome = "repaired"
	OutcomeRecreated Outcome = "recreated"
	OutcomeUnchanged Outcome = "unchanged"
	// OutcomeDivergentNotRepaired: the consumer differs in a field NATS cannot update and still has pending or
	// unacknowledged messages. It is returned as it is (updatable fields and the marker are repaired); once it has
	// drained, the next Ensure recreates it.
	OutcomeDivergentNotRepaired Outcome = "divergent_not_repaired"
)

func Ensure(ctx context.Context, js jsport.JetStream, stream, filter, owner, key string, cfg jetstream.ConsumerConfig) (*Handle, Outcome, error) {
	if js == nil || stream == "" || filter == "" || strings.TrimSpace(owner) == "" || strings.TrimSpace(key) == "" {
		return nil, "", failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	if err := checkOwnerConfig(cfg); err != nil {
		return nil, "", err
	}
	if cfg.MaxDeliver != 0 && cfg.MaxDeliver != -1 {
		return nil, "", failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	if _, ok := cfg.Metadata[MetadataOwner]; ok {
		return nil, "", failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	if _, ok := cfg.Metadata[MetadataKey]; ok {
		return nil, "", failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	want := cfg
	want.MaxDeliver = -1
	want.FilterSubject = filter
	want.Metadata = maps.Clone(cfg.Metadata)
	if want.Metadata == nil {
		want.Metadata = map[string]string{}
	}
	want.Metadata[MetadataOwner] = owner
	want.Metadata[MetadataKey] = key

	h := &Handle{js: js, stream: stream, durable: cfg.Durable, filter: filter}

	consumer, err := js.Consumer(ctx, stream, h.durable)
	if err != nil {
		switch {
		case notFound(err):
			return h.createWanted(ctx, want)
		case errors.Is(err, jetstream.ErrNotPullConsumer):
			return nil, "", failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerMismatch)
		}
		return nil, "", sdkFailure(ctx, err)
	}
	info, err := fetchInfo(ctx, consumer)
	if err != nil {
		if notFound(err) {
			return h.createWanted(ctx, want)
		}
		return nil, "", err
	}
	actual := info.Config
	if info.Stream != stream || actual.Durable != h.durable ||
		actual.FilterSubject != filter || len(actual.FilterSubjects) != 0 ||
		actual.DeliverSubject != "" || actual.DeliverGroup != "" {
		return nil, "", failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerMismatch)
	}
	currentOwner := actual.Metadata[MetadataOwner]
	if currentOwner != "" && currentOwner != owner {
		return nil, "", failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerOwnedByAnother)
	}
	adopting := currentOwner == ""

	updatable := updatableDivergence(actual, want)
	immutable := immutableDivergence(actual, want)
	repaired := false
	if len(updatable) != 0 {
		updated, err := js.UpdateConsumer(ctx, stream, overlay(actual, want))
		if err != nil {
			if notFound(err) {
				return nil, "", failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerNotFound)
			}
			return nil, "", sdkFailure(ctx, err)
		}
		if updated == nil {
			return nil, "", failure.New(failure.StageConsumer, failure.ClassUnavailable, ReasonJetStreamFailure)
		}
		consumer = updated
		repaired = true
		if len(immutable) != 0 {
			if info, err = fetchInfo(ctx, consumer); err != nil {
				return nil, "", err
			}
		}
	}
	if len(immutable) != 0 {
		if info.NumPending != 0 || info.NumAckPending != 0 {
			h.setConsumer(consumer)
			return h, OutcomeDivergentNotRepaired, nil
		}
		if err := h.js.DeleteConsumer(ctx, stream, h.durable); err != nil && !notFound(err) {
			return nil, "", sdkFailure(ctx, err)
		}
		h2, _, err := h.createWanted(ctx, want)
		if err != nil {
			return nil, "", err
		}
		return h2, OutcomeRecreated, nil
	}
	h.setConsumer(consumer)
	switch {
	case adopting:
		return h, OutcomeAdopted, nil
	case repaired:
		return h, OutcomeRepaired, nil
	}
	return h, OutcomeUnchanged, nil
}

func (h *Handle) setConsumer(c jetstream.Consumer) {
	h.mu.Lock()
	h.consumer = c
	h.mu.Unlock()
}

func (h *Handle) createWanted(ctx context.Context, want jetstream.ConsumerConfig) (*Handle, Outcome, error) {
	consumer, err := h.js.CreateConsumer(ctx, h.stream, want)
	if err != nil {
		if errors.Is(err, jetstream.ErrConsumerExists) || errors.Is(err, jetstream.ErrConsumerNameAlreadyInUse) {
			return nil, "", failure.New(failure.StageConsumer, failure.ClassRejected, ReasonConsumerExistsDiffers)
		}
		return nil, "", sdkFailure(ctx, err)
	}
	if consumer == nil {
		return nil, "", failure.New(failure.StageConsumer, failure.ClassUnavailable, ReasonJetStreamFailure)
	}
	h.setConsumer(consumer)
	return h, OutcomeCreated, nil
}

func fetchInfo(ctx context.Context, consumer jetstream.Consumer) (*jetstream.ConsumerInfo, error) {
	info, err := consumer.Info(ctx)
	if err != nil {
		if notFound(err) {
			return nil, err
		}
		return nil, sdkFailure(ctx, err)
	}
	if info == nil {
		return nil, failure.New(failure.StageConsumer, failure.ClassUnavailable, ReasonJetStreamFailure)
	}
	return info, nil
}

// updatableDivergence names the fields NATS can change in place whose value differs from the requested one. Only
// fields the caller set (non-zero) and the fields Core owns (MaxDeliver, the marker) are compared: NATS fills
// defaults for the others, and an unset field never counts as a divergence.
func updatableDivergence(actual, want jetstream.ConsumerConfig) []string {
	var d []string
	add := func(differs bool, name string) {
		if differs {
			d = append(d, name)
		}
	}
	add(actual.MaxDeliver != want.MaxDeliver, "MaxDeliver")
	add(want.Description != "" && actual.Description != want.Description, "Description")
	add(want.AckWait != 0 && actual.AckWait != want.AckWait, "AckWait")
	add(len(want.BackOff) != 0 && !slices.Equal(actual.BackOff, want.BackOff), "BackOff")
	add(want.RateLimit != 0 && actual.RateLimit != want.RateLimit, "RateLimit")
	add(want.SampleFrequency != "" && actual.SampleFrequency != want.SampleFrequency, "SampleFrequency")
	add(want.MaxAckPending != 0 && actual.MaxAckPending != want.MaxAckPending, "MaxAckPending")
	add(want.HeadersOnly && !actual.HeadersOnly, "HeadersOnly")
	add(want.MaxRequestBatch != 0 && actual.MaxRequestBatch != want.MaxRequestBatch, "MaxRequestBatch")
	add(want.MaxRequestExpires != 0 && actual.MaxRequestExpires != want.MaxRequestExpires, "MaxRequestExpires")
	add(want.MaxRequestMaxBytes != 0 && actual.MaxRequestMaxBytes != want.MaxRequestMaxBytes, "MaxRequestMaxBytes")
	add(want.InactiveThreshold != 0 && actual.InactiveThreshold != want.InactiveThreshold, "InactiveThreshold")
	add(want.Replicas != 0 && actual.Replicas != want.Replicas, "Replicas")
	add(want.PauseUntil != nil && (actual.PauseUntil == nil || !actual.PauseUntil.Equal(*want.PauseUntil)), "PauseUntil")
	add(want.PriorityPolicy != jetstream.PriorityPolicyNone && actual.PriorityPolicy != want.PriorityPolicy, "PriorityPolicy")
	add(want.PinnedTTL != 0 && actual.PinnedTTL != want.PinnedTTL, "PinnedTTL")
	add(len(want.PriorityGroups) != 0 && !slices.Equal(actual.PriorityGroups, want.PriorityGroups), "PriorityGroups")
	for k, v := range want.Metadata { // the marker and the caller's own keys; keys NATS adds itself are not compared
		if got, ok := actual.Metadata[k]; !ok || got != v {
			add(true, "Metadata["+k+"]")
		}
	}
	return d
}

// immutableDivergence names the fields NATS refuses to change on an existing consumer (checkNewConsumerConfig in
// nats-server v2.15.1: deliver policy, storage type, start sequence, start time, ack policy, replay policy,
// max waiting; direct, sourcing, heartbeat, flow control and the push/pull mode are not in ConsumerConfig of a pull
// consumer built by Core). DeliverPolicy, AckPolicy and ReplayPolicy are always sent by the SDK (their zero value
// is the NATS default, "all", "explicit", "instant"), so they are always compared; the others only when the caller set them.
func immutableDivergence(actual, want jetstream.ConsumerConfig) []string {
	var d []string
	add := func(differs bool, name string) {
		if differs {
			d = append(d, name)
		}
	}
	add(actual.DeliverPolicy != want.DeliverPolicy, "DeliverPolicy")
	add(actual.AckPolicy != want.AckPolicy, "AckPolicy")
	add(actual.ReplayPolicy != want.ReplayPolicy, "ReplayPolicy")
	add(want.OptStartSeq != 0 && actual.OptStartSeq != want.OptStartSeq, "OptStartSeq")
	add(want.OptStartTime != nil && (actual.OptStartTime == nil || !actual.OptStartTime.Equal(*want.OptStartTime)), "OptStartTime")
	add(want.MaxWaiting != 0 && actual.MaxWaiting != want.MaxWaiting, "MaxWaiting")
	add(want.MemoryStorage && !actual.MemoryStorage, "MemoryStorage")
	return d
}

// overlay is the configuration an in-place update sends: NATS replaces the whole configuration, so it starts from
// the actual one (the immutable fields and every field the caller left unset stay as they are) and takes from want
// the fields the caller set and the fields Core owns.
func overlay(actual, want jetstream.ConsumerConfig) jetstream.ConsumerConfig {
	out := actual
	out.MaxDeliver = want.MaxDeliver
	if want.Description != "" {
		out.Description = want.Description
	}
	if want.AckWait != 0 {
		out.AckWait = want.AckWait
	}
	if len(want.BackOff) != 0 {
		out.BackOff = want.BackOff
	}
	if want.RateLimit != 0 {
		out.RateLimit = want.RateLimit
	}
	if want.SampleFrequency != "" {
		out.SampleFrequency = want.SampleFrequency
	}
	if want.MaxAckPending != 0 {
		out.MaxAckPending = want.MaxAckPending
	}
	if want.HeadersOnly {
		out.HeadersOnly = true
	}
	if want.MaxRequestBatch != 0 {
		out.MaxRequestBatch = want.MaxRequestBatch
	}
	if want.MaxRequestExpires != 0 {
		out.MaxRequestExpires = want.MaxRequestExpires
	}
	if want.MaxRequestMaxBytes != 0 {
		out.MaxRequestMaxBytes = want.MaxRequestMaxBytes
	}
	if want.InactiveThreshold != 0 {
		out.InactiveThreshold = want.InactiveThreshold
	}
	if want.Replicas != 0 {
		out.Replicas = want.Replicas
	}
	if want.PauseUntil != nil {
		out.PauseUntil = want.PauseUntil
	}
	if want.PriorityPolicy != jetstream.PriorityPolicyNone {
		out.PriorityPolicy = want.PriorityPolicy
	}
	if want.PinnedTTL != 0 {
		out.PinnedTTL = want.PinnedTTL
	}
	if len(want.PriorityGroups) != 0 {
		out.PriorityGroups = want.PriorityGroups
	}
	out.Metadata = maps.Clone(actual.Metadata)
	if out.Metadata == nil {
		out.Metadata = map[string]string{}
	}
	maps.Copy(out.Metadata, want.Metadata)
	return out
}

const (
	SkipWantedFailed      = "wanted_failed"
	SkipMarkerIncomplete  = "marker_incomplete"
	SkipChangedBeforeDrop = "changed_before_drop"
	SkipDeleteFailed      = "delete_failed"
)

type SweepSkip struct {
	Name   string
	Reason string
	Err    error
}

type SweepReport struct {
	Kept     []string
	TooYoung []string
	Deleted  []string
	Skipped  []SweepSkip
	NotOwned int
}

func Sweep(ctx context.Context, js jsport.JetStream, stream, owner string, grace time.Duration, now time.Time,
	wanted func(ctx context.Context, key string) (bool, error)) (SweepReport, error) {
	var report SweepReport
	if js == nil || stream == "" || strings.TrimSpace(owner) == "" || wanted == nil {
		return report, failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	listed, err := listConsumers(ctx, js, stream)
	if err != nil {
		return report, err
	}
	for _, info := range listed {
		if err := ctx.Err(); err != nil {
			return report, sdkFailure(ctx, err)
		}
		name := info.Name
		if info.Config.Metadata[MetadataOwner] != owner {
			report.NotOwned++
			continue
		}
		key := info.Config.Metadata[MetadataKey]
		if key == "" {
			report.Skipped = append(report.Skipped, SweepSkip{Name: name, Reason: SkipMarkerIncomplete})
			continue
		}
		if now.Sub(info.Created) < grace {
			report.TooYoung = append(report.TooYoung, name)
			continue
		}
		keep, err := wanted(ctx, key)
		if err != nil {
			report.Skipped = append(report.Skipped, SweepSkip{Name: name, Reason: SkipWantedFailed, Err: err})
			continue
		}
		if keep {
			report.Kept = append(report.Kept, name)
			continue
		}
		// The listing is a snapshot: read the consumer again so that one another replica has just recreated under
		// the same name is not deleted on the strength of the old one.
		consumer, err := js.Consumer(ctx, stream, name)
		if err != nil {
			if notFound(err) {
				continue
			}
			report.Skipped = append(report.Skipped, SweepSkip{Name: name, Reason: SkipDeleteFailed, Err: sdkFailure(ctx, err)})
			continue
		}
		current, err := fetchInfo(ctx, consumer)
		if err != nil {
			if notFound(err) {
				continue
			}
			report.Skipped = append(report.Skipped, SweepSkip{Name: name, Reason: SkipDeleteFailed, Err: err})
			continue
		}
		if !current.Created.Equal(info.Created) || current.Config.Metadata[MetadataOwner] != owner || current.Config.Metadata[MetadataKey] != key {
			report.Skipped = append(report.Skipped, SweepSkip{Name: name, Reason: SkipChangedBeforeDrop})
			continue
		}
		if err := js.DeleteConsumer(ctx, stream, name); err != nil && !notFound(err) {
			report.Skipped = append(report.Skipped, SweepSkip{Name: name, Reason: SkipDeleteFailed, Err: sdkFailure(ctx, err)})
			continue
		}
		report.Deleted = append(report.Deleted, name)
	}
	return report, nil
}

// listFailure maps an error of reading the stream or listing its consumers. A stream that is not there is the
// process configuration, not an answer.
func listFailure(ctx context.Context, err error) error {
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return failure.New(failure.StageConsumer, failure.ClassConfig, ReasonInvalidConsumerConfig)
	}
	return sdkFailure(ctx, err)
}

// listConsumers is every consumer of the stream, all pages. A listing that fails part-way is an error, never a
// shorter list.
func listConsumers(ctx context.Context, js jsport.JetStream, stream string) ([]*jetstream.ConsumerInfo, error) {
	reader, ok := js.(jsport.StreamReader)
	if !ok {
		return nil, failure.New(failure.StageConsumer, failure.ClassConfig, ReasonInvalidConsumerConfig)
	}
	st, err := reader.Stream(ctx, stream)
	if err != nil {
		return nil, listFailure(ctx, err)
	}
	lister := st.ListConsumers(ctx)
	var listed []*jetstream.ConsumerInfo
	for info := range lister.Info() {
		listed = append(listed, info)
	}
	if err := lister.Err(); err != nil {
		return nil, listFailure(ctx, err)
	}
	return listed, nil
}

type OwnedConsumer struct {
	Name    string
	Key     string // the owner's key; empty if the marker has an owner but no key
	Created time.Time
}

func Owned(ctx context.Context, js jsport.JetStream, stream, owner string) ([]OwnedConsumer, error) {
	if js == nil || stream == "" || strings.TrimSpace(owner) == "" {
		return nil, failure.New(failure.StageConsumer, failure.ClassInvalid, ReasonInvalidConsumerConfig)
	}
	listed, err := listConsumers(ctx, js, stream)
	if err != nil {
		return nil, err
	}
	var owned []OwnedConsumer
	for _, info := range listed {
		if info.Config.Metadata[MetadataOwner] == owner {
			owned = append(owned, OwnedConsumer{Name: info.Name, Key: info.Config.Metadata[MetadataKey], Created: info.Created})
		}
	}
	return owned, nil
}
