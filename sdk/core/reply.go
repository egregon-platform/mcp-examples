package core

import (
	"context"
	"errors"
	"fmt"
	"sync"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/credential"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/envelope"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jws"
)

type ReplyKind = messagingv1alpha1.ReplyInfo_Kind

const (
	ReplyProgress = messagingv1alpha1.ReplyInfo_PROGRESS
	ReplyFinal    = messagingv1alpha1.ReplyInfo_FINAL
)

const (
	ReasonReplyAfterFinal        = "reply_after_final"
	ReasonReplySequenceExhausted = "reply_sequence_exhausted"
	ReasonReplyOriginBadAttempt  = "reply_origin_bad_attempt"
	ReasonPacketNotAReply        = "packet_not_a_reply"
	// ReasonReplyTooLarge: the reply cannot be published whole, because its message on the wire exceeds the max payload of the connection. Nothing was
	// signed beyond the bound or published, the FINAL slot stays open, and ReplySizeOf says how large the message is. The same payload fails again.
	ReasonReplyTooLarge = "reply_too_large"
)

type ReplySize struct {
	Bytes int
	Max   int64
	Exact bool
}

func (s ReplySize) Error() string {
	if s.Exact {
		return fmt.Sprintf("the reply message is %d bytes, the transport accepts at most %d", s.Bytes, s.Max)
	}
	return fmt.Sprintf("the reply message is at least %d bytes, the transport accepts at most %d", s.Bytes, s.Max)
}

func ReplySizeOf(err error) (ReplySize, bool) {
	var size ReplySize
	if errors.As(err, &size) {
		return size, true
	}
	return ReplySize{}, false
}

func (c *Client) ReplyCapacity() (int64, error) { return c.publisher.MaxPayload() }

// Publishing a ReplyPacket again (see Client.PublishReply) stores nothing new inside the stream's deduplication window, and so does preparing the same answer again: the reply id is derived from the request id.
type ReplyPacket struct {
	Subject  string
	MsgID    string
	Data     []byte
	Kind     ReplyKind
	Sequence uint32
}

// ReplySession is not reply-correlation state: what the caller accumulates about replies (duplicates, the first FINAL, refinement of an unknown outcome) belongs to the caller's store.
type ReplySession struct {
	client  *Client
	request VerifiedRequest

	mu    sync.Mutex
	last  uint32
	final bool
}

func (c *Client) NewReplySession(request VerifiedRequest) (*ReplySession, error) {
	if err := request.requireVerified(); err != nil {
		return nil, err
	}
	return &ReplySession{client: c, request: request}, nil
}

// ReplyOrigin is the durable record of the request a ReplySession answers: the
// exact bytes of the verified request Envelope and the attempt (the request's
// Deliveries at the time the session was made). It is a plain value that
// round-trips through JSON, so a responder can persist it and resume the reply
// stream after a restart (Client.ResumeReplySession).
//
// The origin is a record, not authority. A reply is authentic because AuthServer
// signs its reply JWT over the exact reply bytes, and only if the workload may
// answer as the reply's sender; whoever holds an origin gains nothing from it.
// The reader correlates a reply against the request it knows itself.
type ReplyOrigin struct {
	Envelope []byte `json:"envelope"`
	Attempt  uint32 `json:"attempt"`
}

func (v VerifiedRequest) ReplyOrigin() ReplyOrigin {
	wire, err := envelope.Encode(v.envelope)
	if err != nil {
		return ReplyOrigin{}
	}
	return ReplyOrigin{Envelope: wire, Attempt: v.delivery.Deliveries}
}

// ResumeReplySession continues the reply stream of a delivery after a restart of
// the responder. lastSequence is the highest sequence the responder persisted as
// used (0: none yet); the next reply is numbered lastSequence+1 and the FINAL slot
// is open. The caller must persist the sequence of every reply it prepares:
// reusing a sequence produces a duplicate (attempt, sequence), which readers
// ignore. An invalid or blank origin, or Attempt 0, is refused with ClassInvalid
// before anything is read or published.
func (c *Client) ResumeReplySession(o ReplyOrigin, lastSequence uint32) (*ReplySession, error) {
	if o.Attempt == 0 {
		return nil, failure.New(failure.StageReply, failure.ClassInvalid, ReasonReplyOriginBadAttempt)
	}
	env, err := envelope.DecodeRecordedRequest(o.Envelope)
	if err != nil {
		return nil, err
	}
	request := VerifiedRequest{envelope: env, delivery: delivery{Deliveries: o.Attempt}, verified: true}
	return &ReplySession{client: c, request: request, last: lastSequence}, nil
}

// PrepareProgress builds and authenticates the next PROGRESS reply, without
// publishing it. A sequence number is spent even if the call fails; gaps are allowed (a failed
// PrepareFinal, unlike this, gives its number back).
func (s *ReplySession) PrepareProgress(ctx context.Context, payload *anypb.Any) (ReplyPacket, error) {
	sequence, err := s.next(false)
	if err != nil {
		return ReplyPacket{}, err
	}
	return s.client.prepareReply(ctx, s.request, payload, messagingv1alpha1.ReplyInfo_PROGRESS, sequence)
}

// PrepareFinal builds and authenticates the FINAL reply of the attempt, without
// publishing it. It succeeds once: after a successful call every further
// PrepareProgress or PrepareFinal is refused with ClassInvalid
// ReasonReplyAfterFinal. If the call itself fails, no FINAL has been prepared and
// it may be repeated; the sequence number it took is given back, so a FINAL that
// finally succeeds carries the number it would have had without the failed tries
// (a delivery that publishes a frozen terminal depends on this: its FINAL must be
// ReplyInfo.sequence 1). To send the same FINAL again, publish the returned packet
// again (PublishReply), or re-authenticate it (ReissueReplyToken).
func (s *ReplySession) PrepareFinal(ctx context.Context, payload *anypb.Any) (ReplyPacket, error) {
	sequence, err := s.next(true)
	if err != nil {
		return ReplyPacket{}, err
	}
	packet, err := s.client.prepareReply(ctx, s.request, payload, messagingv1alpha1.ReplyInfo_FINAL, sequence)
	if err != nil {
		s.mu.Lock()
		s.final = false
		if s.last == sequence {
			s.last--
		}
		s.mu.Unlock()
		return ReplyPacket{}, err
	}
	return packet, nil
}

func (s *ReplySession) next(final bool) (uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.final {
		return 0, failure.New(failure.StageReply, failure.ClassInvalid, ReasonReplyAfterFinal)
	}
	if s.last == ^uint32(0) {
		return 0, failure.New(failure.StageReply, failure.ClassInvalid, ReasonReplySequenceExhausted)
	}
	s.last++
	s.final = final
	return s.last, nil
}

func (s *ReplySession) Progress(ctx context.Context, payload *anypb.Any) (PublishResult, error) {
	packet, err := s.PrepareProgress(ctx, payload)
	if err != nil {
		return notPublished(err)
	}
	return s.client.PublishReply(ctx, packet)
}

func (s *ReplySession) Final(ctx context.Context, payload *anypb.Any) (PublishResult, error) {
	packet, err := s.PrepareFinal(ctx, payload)
	if err != nil {
		return notPublished(err)
	}
	return s.client.PublishReply(ctx, packet)
}

// The workload token goes only to AuthServer.
func (c *Client) prepareReply(ctx context.Context, request VerifiedRequest, payload *anypb.Any, kind ReplyKind, sequence uint32) (ReplyPacket, error) {
	info := &messagingv1alpha1.ReplyInfo{Attempt: request.delivery.Deliveries, Sequence: sequence, Kind: kind}
	out, err := envelope.PrepareReply(request.envelope, payload, info)
	if err != nil {
		return ReplyPacket{}, err
	}
	subject, err := c.mapper.RecipientSubject(ctx, out.Envelope.GetWorkspace(), out.Recipient)
	if err != nil {
		return ReplyPacket{}, err
	}
	msgID := out.Envelope.GetId()
	// The sealed message contains the envelope bytes, so a reply whose envelope alone is over the limit is refused before AuthServer signs it.
	if err := c.replyFits(msgID, out.Wire, false); err != nil {
		return ReplyPacket{}, err
	}
	data, err := c.authenticateReply(ctx, out.Wire)
	if err != nil {
		return ReplyPacket{}, err
	}
	if err := c.replyFits(msgID, data, true); err != nil {
		return ReplyPacket{}, err
	}
	return ReplyPacket{Subject: subject, MsgID: msgID, Data: data, Kind: kind, Sequence: sequence}, nil
}

func (c *Client) replyFits(msgID string, data []byte, exact bool) error {
	bytes, limit, err := c.publisher.WireSize(msgID, data)
	if err != nil {
		return err
	}
	if int64(bytes) <= limit {
		return nil
	}
	size := ReplySize{Bytes: bytes, Max: limit, Exact: exact}
	return failure.Wrap(failure.StageReply, failure.ClassInvalid, ReasonReplyTooLarge, size)
}

func (c *Client) authenticateReply(ctx context.Context, wire []byte) ([]byte, error) {
	workloadToken, err := credential.Fetch(ctx, c.tokens)
	if err != nil {
		return nil, err
	}
	jwt, err := c.auth.IssueReplyToken(ctx, workloadToken, wire)
	if err != nil {
		return nil, err
	}
	return envelope.Seal(jwt, wire)
}

// ReissueReplyToken returns the same reply (the same Envelope bytes and id) with a
// freshly issued reply JWT, for a republish whose original token has aged: a reply
// is accepted only if it is STORED while its token is valid, so a republish that
// is not deduplicated must carry a token that is valid when it is stored.
func (c *Client) ReissueReplyToken(ctx context.Context, packet ReplyPacket) (ReplyPacket, error) {
	outer, err := envelope.OpenAuthEnvelope(packet.Data)
	if err != nil {
		return ReplyPacket{}, err
	}
	in, err := envelope.Decode(outer.Value)
	if err != nil || in.Envelope.GetId() != packet.MsgID || in.Envelope.GetReply() == nil || in.Envelope.InReplyTo == nil {
		return ReplyPacket{}, failure.New(failure.StageReply, failure.ClassInvalid, ReasonPacketNotAReply)
	}
	data, err := c.authenticateReply(ctx, outer.Value)
	if err != nil {
		return ReplyPacket{}, err
	}
	packet.Data = data
	return packet, nil
}

// PublishReply publishes a reply packet with Nats-Msg-Id = the reply id and returns
// when the broker confirms it. A publish without a confirmation is repeated with the
// same bytes while the reply token is valid and ctx lasts (a reply counts only if it
// is stored while its token is valid); after that the outcome is OutcomeUnknown.
// Inside the stream's deduplication window a second PublishReply of the same packet
// is not stored again and is acknowledged with PubAck.Duplicate, which is how a
// responder safely republishes after an unknown outcome and only then acknowledges
// the command.
func (c *Client) PublishReply(ctx context.Context, packet ReplyPacket) (PublishResult, error) {
	outer, err := envelope.OpenAuthEnvelope(packet.Data)
	if err != nil {
		return notPublished(err)
	}
	in, err := envelope.Decode(outer.Value)
	if err != nil || in.Envelope.GetId() != packet.MsgID || in.Envelope.GetReply() == nil || in.Envelope.InReplyTo == nil {
		return notPublished(failure.New(failure.StagePublish, failure.ClassInvalid, ReasonPacketNotAReply))
	}
	subject, err := c.mapper.RecipientSubject(ctx, in.Envelope.GetWorkspace(), in.Recipient)
	if err != nil {
		return notPublished(err)
	}
	if subject != packet.Subject {
		return notPublished(failure.New(failure.StagePublish, failure.ClassInvalid, ReasonPacketSubjectMismatch))
	}
	tokenExpiry, err := jws.UnverifiedExpiry(outer.JWT)
	if err != nil {
		return notPublished(err)
	}
	return c.traceReply(ctx, in, func(ctx context.Context) (PublishResult, error) {
		return c.publisher.Publish(ctx, packet.Subject, packet.Data, packet.MsgID, tokenExpiry)
	})
}
