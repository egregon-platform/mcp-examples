package core

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/envelope"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsconsumer"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/operationjwt"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/replyjwt"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/termreason"
)

// KnownRequest is trusted state of a call the caller made earlier: the command
// as sent, the expected Responder (trust domain and ServiceAccount identity) and
// the payload type_urls allowed in its PROGRESS replies and in its FINAL reply
// (DeliveryFailure is always allowed as FINAL). Nothing in it comes from the
// received packet.
type KnownRequest = envelope.KnownRequest

// KnownRequestLookup is caller-owned. correlationHint is the packet's
// in_reply_to: an unverified hint used only to find the call. Return
// ErrUnknownRequest when the request is not known; any other error means the
// caller's store is unavailable.
type KnownRequestLookup = envelope.KnownRequestLookup

var ErrUnknownRequest = envelope.ErrUnknownRequest

// CommandReceiveConfig is the trusted configuration of a command reader. The
// reader's mode is this choice of Commands, never the content of a packet.
type CommandReceiveConfig struct {
	// Recipients gives the current UID of the addressed resource; the UID in the
	// message is only compared with it.
	Recipients   RecipientLookup
	PayloadTypes []string
	Pull         []jetstream.PullMessagesOpt
}

type ReplyReceiveConfig struct {
	Requests KnownRequestLookup
	Pull     []jetstream.PullMessagesOpt
}

type CommandReader struct {
	consumer *Consumer
	cfg      CommandReceiveConfig
	pull     *jsconsumer.Pull
}

// Commands starts a command reader. A reader must be created separately for a
// reply consumer's packets: the two modes never share a verifier.
func (c *Consumer) Commands(cfg CommandReceiveConfig) (*CommandReader, error) {
	if err := addressing.ValidateLookup(cfg.Recipients); err != nil {
		return nil, err
	}
	if err := envelope.ValidateAllowedTypes(cfg.PayloadTypes); err != nil {
		return nil, err
	}
	cfg.PayloadTypes = slices.Clone(cfg.PayloadTypes)
	pull, err := c.handle.Open(cfg.Pull...)
	if err != nil {
		return nil, err
	}
	return &CommandReader{consumer: c, cfg: cfg, pull: pull}, nil
}

// Next returns the next received message with its verification result. The
// error is for reading only: ctx ended (the context error itself), the reader
// was stopped or drained (ClassClosed), or the SDK failed. A message that fails
// verification is a delivery in the Rejected or Unavailable state, not an error.
func (r *CommandReader) Next(ctx context.Context) (CommandDelivery, error) {
	msg, err := r.pull.Next(ctx)
	if err != nil {
		return CommandDelivery{}, err
	}
	d := r.verify(ctx, msg)
	r.consumer.client.emitDelivery(ctx, d)
	return d, nil
}

func (r *CommandReader) verify(ctx context.Context, msg jetstream.Msg) CommandDelivery {
	d := r.admit(ctx, msg)
	if d.state == DeliveryUnavailable {
		d.unavailable = &unavailableVerification{reader: r, msg: msg}
		if stored, err := r.consumer.storageTime(jsconsumer.NewAckHandle(msg)); err == nil {
			d.holdLimit, d.holdLimitKnown = stored.Add(r.consumer.client.streamMaxAge), true
		}
	}
	return d
}

// admit is the command admission pipeline; the order is part of the contract.
func (r *CommandReader) admit(ctx context.Context, msg jetstream.Msg) CommandDelivery {
	c := r.consumer.client
	handle := jsconsumer.NewAckHandle(msg)

	outer, err := envelope.OpenAuthEnvelope(msg.Data())
	if err != nil {
		return refusedCommand(handle, err)
	}
	grant, err := c.operation.Verify(ctx, outer.JWT)
	if err != nil {
		return refusedCommand(handle, err)
	}
	if err = grant.CheckBody(outer.Value); err != nil {
		return refusedCommand(handle, err)
	}
	in, err := envelope.Decode(outer.Value)
	if err != nil {
		return refusedCommand(handle, err)
	}
	handle = handle.ForRequest(in.Envelope.GetId(), termRecipient(in.Recipient))
	workspace := in.Envelope.GetWorkspace()
	if err = grant.CheckBinding(workspace, in.Sender); err != nil {
		return refusedCommand(handle, err)
	}
	if err = r.consumer.scope.CheckMember(workspace, in.Recipient); err != nil {
		return refusedCommand(handle, err)
	}
	if err = c.mapper.CheckDelivered(ctx, workspace, in.Recipient, msg.Subject()); err != nil {
		return refusedCommand(handle, err)
	}
	if err = addressing.CheckLifetime(ctx, r.cfg.Recipients, workspace, in.Recipient, in.Envelope.GetVerb()); err != nil {
		return refusedCommand(handle, err)
	}
	if err = envelope.CheckCommandShape(in.Envelope); err != nil {
		return refusedCommand(handle, err)
	}
	if err = envelope.CheckPayloadType(in.Envelope, r.cfg.PayloadTypes); err != nil {
		return refusedCommand(handle, err)
	}
	// A command is judged at the instant the broker stored it, as replies are: the
	// same stored message is admitted or refused identically on every delivery.
	stored, err := r.consumer.storageTime(handle)
	if err != nil {
		return refusedCommand(handle, err)
	}
	admission, err := grant.Admit(stored)
	if err != nil {
		return refusedCommand(handle, err)
	}
	delivered, err := deliveryOf(handle)
	if err != nil {
		return refusedCommand(handle, err)
	}
	request := newVerifiedRequest(in, grant, delivered, stored.Add(c.streamMaxAge))
	if delivered.Deliveries > request.MaxDeliveries() {
		limit := failure.New(failure.StageAdmit, failure.ClassRejected, ReasonRedeliveryLimit)
		return CommandDelivery{state: DeliveryRedeliveryLimit, request: request, refusal: limit, handle: handle.Refused(limit)}
	}
	if admission == operationjwt.AdmissionExpired {
		expired := failure.New(failure.StageAdmit, failure.ClassRejected, operationjwt.ReasonExpired)
		return CommandDelivery{state: DeliveryExpired, request: request, refusal: expired, handle: handle.Refused(expired)}
	}
	return CommandDelivery{state: DeliveryAdmitted, command: Command{request: request}, handle: handle}
}

// Stop ends reading and discards the messages received but not yet returned by Next; they are not acknowledged, so the
// broker redelivers them after AckWait. Drain ends pulling but keeps those messages available to Next. Neither
// acknowledges, deletes the consumer or closes the caller's connection.
func (r *CommandReader) Stop()  { r.pull.Stop() }
func (r *CommandReader) Drain() { r.pull.Drain() }

type ReplyReader struct {
	consumer *Consumer
	cfg      ReplyReceiveConfig
	pull     *jsconsumer.Pull
}

func (c *Consumer) Replies(cfg ReplyReceiveConfig) (*ReplyReader, error) {
	if c.client.reply == nil {
		return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonReplyTrustNotConfigured)
	}
	if err := envelope.ValidateKnownRequestLookup(cfg.Requests); err != nil {
		return nil, err
	}
	pull, err := c.handle.Open(cfg.Pull...)
	if err != nil {
		return nil, err
	}
	return &ReplyReader{consumer: c, cfg: cfg, pull: pull}, nil
}

func (r *ReplyReader) Next(ctx context.Context) (ReplyDelivery, error) {
	msg, err := r.pull.Next(ctx)
	if err != nil {
		return ReplyDelivery{}, err
	}
	delivery := r.verify(ctx, msg)
	delivery.uncorrelated = &uncorrelatedVerification{reader: r, msg: msg}
	return delivery, nil
}

// verify is the reply admission pipeline; the order is part of the contract. The
// only network source is the AuthServer JWKS (cached); no token is issued here.
func (r *ReplyReader) verify(ctx context.Context, msg jetstream.Msg) ReplyDelivery {
	c := r.consumer.client
	handle := jsconsumer.NewAckHandle(msg)

	outer, err := envelope.OpenAuthEnvelope(msg.Data())
	if err != nil {
		return refusedReply(handle, err)
	}
	in, err := envelope.Decode(outer.Value)
	if err != nil {
		return refusedReply(handle, err)
	}
	handle = handle.ForRequest(in.Envelope.GetId(), termRecipient(in.Recipient))
	known, err := envelope.ResolveKnownRequest(ctx, r.cfg.Requests, in.Envelope.GetInReplyTo())
	if err != nil {
		return refusedReply(handle, err)
	}
	grant, err := c.reply.Verify(ctx, outer.JWT)
	if err != nil {
		return refusedReply(handle, err)
	}
	if err = grant.CheckBody(outer.Value); err != nil {
		return refusedReply(handle, err)
	}
	workspace := in.Envelope.GetWorkspace()
	if err = grant.CheckBinding(workspace, in.Sender); err != nil {
		return refusedReply(handle, err)
	}
	if err = grant.CheckResponder(known.Responder); err != nil {
		return refusedReply(handle, err)
	}
	stored, err := r.consumer.storageTime(handle)
	if err != nil {
		return refusedReply(handle, err)
	}
	storedErr := grant.CheckStoredAt(stored)
	if storedErr != nil && !isExpiredReplyToken(storedErr) {
		return refusedReply(handle, storedErr)
	}
	if err = r.checkReplyAgainstRequest(ctx, msg, in, known); err != nil {
		if storedErr != nil {
			return refusedReply(handle, storedErr)
		}
		return refusedReply(handle, err)
	}
	if storedErr != nil {
		refused := refusedReply(handle, storedErr)
		refused.expired = &ExpiredReply{
			ID:        in.Envelope.GetId(),
			InReplyTo: in.Envelope.GetInReplyTo(),
			Final:     in.Envelope.GetReply().GetKind() == ReplyFinal,
			Attempt:   in.Envelope.GetReply().GetAttempt(),
			Sequence:  in.Envelope.GetReply().GetSequence(),
		}
		return refused
	}
	return ReplyDelivery{state: ReplyAccepted, reply: newVerifiedReply(in, stored), handle: handle}
}

// checkReplyAgainstRequest is the part of the reply pipeline after the storage-time check; both the accepted path and
// the expired-token path run it, so the order of these checks has one definition.
func (r *ReplyReader) checkReplyAgainstRequest(ctx context.Context, msg jetstream.Msg, in envelope.Inbound, known envelope.KnownRequest) error {
	workspace := in.Envelope.GetWorkspace()
	if err := envelope.CheckReplyOf(known.Request, in.Envelope); err != nil {
		return err
	}
	if err := r.consumer.scope.CheckMember(workspace, in.Recipient); err != nil {
		return err
	}
	if err := r.consumer.client.mapper.CheckDelivered(ctx, workspace, in.Recipient, msg.Subject()); err != nil {
		return err
	}
	return envelope.CheckReplyPayloadType(known, in.Envelope)
}

func isExpiredReplyToken(err error) bool {
	e, ok := failure.As(err)
	return ok && e.Class == failure.ClassRejected && e.Reason == replyjwt.ReasonExpired
}

// UncorrelatedConfig is the trusted configuration of one ReplyDelivery.VerifyUncorrelated
// call. The owner's decision to accept replies without a KnownRequest is made by
// calling it; nothing in a packet makes it.
type UncorrelatedConfig struct {
	// Recipients confirms that the exact recipient address of the reply, UID
	// included, is a live resource of the reader's owner. Core requires a UID in the
	// reply and compares it with the one Recipients reports as current: a reply for
	// another UID of the same name is refused. The Verb of the key is the reply's.
	Recipients RecipientLookup
	// ProgressTypeURLs are the payload type_urls accepted in PROGRESS replies;
	// may be empty: no PROGRESS reply is then accepted.
	ProgressTypeURLs []string
	// FinalTypeURLs are the payload type_urls accepted in FINAL replies, besides
	// DeliveryFailure, which is always accepted as FINAL. Must not be empty.
	FinalTypeURLs []string
}

// verifyUncorrelated is the uncorrelated reply admission pipeline; the order is
// part of the contract. It is verify without the request-dependent steps (known
// request, expected responder, CheckReplyOf) and with the checks that need no
// request: the shape, the recipient's live UID and the owner's own type sets. The
// only network sources are the AuthServer JWKS (cached) and cfg.Recipients; no
// token is issued here, and nothing is acknowledged.
func (r *ReplyReader) verifyUncorrelated(ctx context.Context, msg jetstream.Msg, cfg UncorrelatedConfig) (UncorrelatedReply, error) {
	if err := addressing.ValidateLookup(cfg.Recipients); err != nil {
		return UncorrelatedReply{}, err
	}
	if err := envelope.ValidateReplyTypeSets(cfg.ProgressTypeURLs, cfg.FinalTypeURLs); err != nil {
		return UncorrelatedReply{}, err
	}
	c := r.consumer.client
	handle := jsconsumer.NewAckHandle(msg)

	outer, err := envelope.OpenAuthEnvelope(msg.Data())
	if err != nil {
		return UncorrelatedReply{}, err
	}
	in, err := envelope.Decode(outer.Value)
	if err != nil {
		return UncorrelatedReply{}, err
	}
	grant, err := c.reply.Verify(ctx, outer.JWT)
	if err != nil {
		return UncorrelatedReply{}, err
	}
	if err = grant.CheckBody(outer.Value); err != nil {
		return UncorrelatedReply{}, err
	}
	workspace := in.Envelope.GetWorkspace()
	if err = grant.CheckBinding(workspace, in.Sender); err != nil {
		return UncorrelatedReply{}, err
	}
	stored, err := r.consumer.storageTime(handle)
	if err != nil {
		return UncorrelatedReply{}, err
	}
	if err = grant.CheckStoredAt(stored); err != nil {
		return UncorrelatedReply{}, err
	}
	if err = envelope.CheckUncorrelatedReply(in.Envelope); err != nil {
		return UncorrelatedReply{}, err
	}
	if err = r.consumer.scope.CheckMember(workspace, in.Recipient); err != nil {
		return UncorrelatedReply{}, err
	}
	if err = c.mapper.CheckDelivered(ctx, workspace, in.Recipient, msg.Subject()); err != nil {
		return UncorrelatedReply{}, err
	}
	if err = addressing.CheckLifetime(ctx, cfg.Recipients, workspace, in.Recipient, in.Envelope.GetVerb()); err != nil {
		return UncorrelatedReply{}, err
	}
	if err = envelope.CheckReplyPayloadTypes(cfg.ProgressTypeURLs, cfg.FinalTypeURLs, in.Envelope); err != nil {
		return UncorrelatedReply{}, err
	}
	return newUncorrelatedReply(in, grant.Responder, stored), nil
}

// storageTime is the broker-assigned storage time of the delivered reply, taken
// from the JetStream delivery of the expected stream and of this consumer. It is
// the only time a reply token is judged at; no field or header of the packet is
// ever consulted.
func (c *Consumer) storageTime(handle AckHandle) (time.Time, error) {
	md, err := handle.Metadata()
	if err != nil {
		return time.Time{}, err
	}
	if md == nil || md.Timestamp.IsZero() || md.Stream != c.client.stream || md.Consumer != c.handle.Durable() {
		return time.Time{}, failure.New(failure.StageReply, failure.ClassProtocol, ReasonUntrustedDelivery)
	}
	return md.Timestamp, nil
}

func deliveryOf(handle AckHandle) (delivery, error) {
	md, err := handle.Metadata()
	if err != nil {
		return delivery{}, err
	}
	if md == nil || md.NumDelivered == 0 || md.NumDelivered > math.MaxUint32 {
		return delivery{}, failure.New(failure.StageAdmit, failure.ClassProtocol, ReasonUntrustedDelivery)
	}
	return delivery{Stream: md.Stream, Consumer: md.Consumer, Deliveries: uint32(md.NumDelivered)}, nil
}

func (r *ReplyReader) Stop()  { r.pull.Stop() }
func (r *ReplyReader) Drain() { r.pull.Drain() }

func termRecipient(id addressing.Identity) termreason.Recipient {
	return termreason.Recipient{Kind: id.Kind.OneofName(), Namespace: id.Namespace, Name: id.Name}
}

// RequestFacts are the facts of a request that a caller rebuilds from its own domain record (request id, Workspace,
// verb, the sender and recipient addresses with their UIDs, the type of the payload that was sent, the expected
// responder and the accepted answer types). A caller that keeps such a record needs no stored copy of the packet it sent.
type RequestFacts = envelope.RequestFacts

func NewKnownRequest(facts RequestFacts) (KnownRequest, error) {
	return envelope.NewKnownRequest(facts)
}
