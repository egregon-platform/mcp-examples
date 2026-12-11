package core

import (
	"context"
	"reflect"
	"time"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/authclient"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/credential"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/envelope"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/operationjwt"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/publish"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/replyjwt"
)

// PublishResult says what is known about whether a message is in the stream.
// Every publishing method returns a non-nil error together with every outcome
// except OutcomePublished. A PubAck means "stored in the stream", not
// "validated by the recipient" or "executed".
type PublishResult = publish.Result

type PublishOutcome = publish.Outcome

const (
	OutcomeNotPublished = publish.OutcomeNotPublished
	OutcomePublished    = publish.OutcomePublished
	// OutcomeUnknown: no confirmation came while the bytes could be published (the
	// admission deadline of a command, the token of a reply, the caller's ctx). Core
	// repeated the same bytes under the same id until then; the message may be stored.
	// The same packet may be published again (see Client.RecoverCommand and Client.PublishReply).
	OutcomeUnknown = publish.OutcomeUnknown
)

type Client struct {
	stream       string
	streamMaxAge time.Duration
	js           JetStream
	now          func() time.Time
	tokens       TokenSource

	mapper    *addressing.Mapper
	clusters  WorkspaceClusterCache
	auth      *authclient.Client
	operation *operationjwt.Verifier
	reply     *replyjwt.Verifier
	publisher *publish.Publisher
}

func NewClient(cfg Config) (*Client, error) {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	c := &Client{stream: cfg.Stream, streamMaxAge: cfg.StreamMaxAge, js: cfg.JetStream, now: now, tokens: cfg.WorkloadToken}

	var err error
	if c.mapper, err = addressing.NewMapper(cfg.Instance, cfg.Workspaces); err != nil {
		return nil, err
	}
	c.clusters, _ = cfg.Workspaces.(WorkspaceClusterCache)
	if err = credential.Validate(cfg.WorkloadToken); err != nil {
		return nil, err
	}
	if reflect.ValueOf(cfg.AuthServer).IsZero() {
		return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonAuthServerNotConfigured)
	}
	if c.auth, err = authclient.New(cfg.AuthServer); err != nil {
		return nil, err
	}
	if c.operation, err = operationjwt.NewVerifier(cfg.Operation, now); err != nil {
		return nil, err
	}
	if !reflect.ValueOf(cfg.ReplyToken).IsZero() {
		if c.reply, err = replyjwt.NewVerifier(cfg.Instance, cfg.ReplyToken, now); err != nil {
			return nil, err
		}
	}
	if cfg.StreamMaxAge <= 0 {
		return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonStreamMaxAgeNotConfigured)
	}
	if c.publisher, err = publish.New(cfg.JetStream, cfg.Stream); err != nil {
		return nil, err
	}
	return c, nil
}

func notPublished(err error) (PublishResult, error) {
	return PublishResult{Outcome: OutcomeNotPublished}, err
}

type CommandOption func(*commandOptions)

type commandOptions struct {
	maxDeliveries uint32
	credential    TokenSource
}

// WithCredential authenticates this one command to AuthServer with source instead of the client's WorkloadToken. A
// service that sends on behalf of an authenticated external party (the key of an ExternalClient) passes that party's
// credential here, per operation: AuthServer decides the operation as the party, and the credential of the service itself
// is never the authority for it. There is no client-wide current credential.
func WithCredential(source TokenSource) CommandOption {
	return func(o *commandOptions) { o.credential = source }
}

// WithMaxDeliveries sets Envelope.max_deliveries: the most deliveries of this
// command that the sender allows, N retries meaning N+1. The default is 1 (no
// redelivery). Zero is refused with ClassInvalid.
func WithMaxDeliveries(n uint32) CommandOption {
	return func(o *commandOptions) { o.maxDeliveries = n }
}

// CommandPacket is the exact authenticated message of one command: the
// AuthEnvelope bytes (the original operation JWT and the exact Envelope bytes),
// the subject it is published to and its Nats-Msg-Id header, which is the
// Envelope.id. A caller does not need to keep it: after a crash it sends the same
// operation again with the same command id (SendCommand), which prepares a new
// packet whose Nats-Msg-Id is the same.
type CommandPacket struct {
	Subject string
	MsgID   string
	Data    []byte
	// AdmissionDeadline is the exp of the operation grant that PrepareCommand verified: the instant after which a
	// recipient no longer admits the command to start. Exact to the nanosecond, so a persisted copy compares Equal.
	// The signed grant stays the only source of it, and a packet whose AdmissionDeadline is not the exp of its own verified grant is refused with
	// ClassInvalid ReasonPacketDeadlineMismatch by PublishCommand and RecoverCommand.
	AdmissionDeadline time.Time
}

// PrepareCommand validates a new command and obtains its grant, but publishes
// nothing. The caller owns the envelope, including its id; core never rewrites
// sender, verb, Workspace or TTL, and the caller leaves max_deliveries 0 (use
// WithMaxDeliveries). Nothing is returned unless AuthServer issued a grant whose
// signature, digest and binding pass the receiver's verification and whose expiry
// is still ahead by this client's clock. The returned packet carries the
// AdmissionDeadline of that verified grant.
func (c *Client) PrepareCommand(ctx context.Context, command *messagingv1alpha1.Envelope, opts ...CommandOption) (CommandPacket, error) {
	options := commandOptions{maxDeliveries: 1}
	for _, o := range opts {
		o(&options)
	}
	out, err := envelope.PrepareCommand(command, options.maxDeliveries)
	if err != nil {
		return CommandPacket{}, err
	}
	subject, err := c.mapper.RecipientSubject(ctx, out.Envelope.GetWorkspace(), out.Recipient)
	if err != nil {
		return CommandPacket{}, err
	}
	tokens := c.tokens
	if options.credential != nil {
		tokens = options.credential
	}
	workloadToken, err := credential.Fetch(ctx, tokens)
	if err != nil {
		return CommandPacket{}, err
	}
	jwt, err := c.auth.IssueOperationToken(ctx, workloadToken, out.Wire)
	if err != nil {
		return CommandPacket{}, err
	}
	data, err := envelope.Seal(jwt, out.Wire)
	if err != nil {
		return CommandPacket{}, err
	}
	packet := CommandPacket{Subject: subject, MsgID: out.Envelope.GetId(), Data: data}
	grant, err := c.verifyCommandPacket(ctx, packet)
	if err != nil {
		return CommandPacket{}, err
	}
	if err = grant.RequireUnexpired(c.now()); err != nil {
		return CommandPacket{}, err
	}
	packet.AdmissionDeadline = grant.Expiry
	return packet, nil
}

func (c *Client) checkCommandPacket(ctx context.Context, packet CommandPacket) (operationjwt.Grant, error) {
	grant, err := c.verifyCommandPacket(ctx, packet)
	if err != nil {
		return operationjwt.Grant{}, err
	}
	if !packet.AdmissionDeadline.Equal(grant.Expiry) {
		return operationjwt.Grant{}, failure.New(failure.StagePublish, failure.ClassInvalid, ReasonPacketDeadlineMismatch)
	}
	return grant, nil
}

// verifyCommandPacket is the local verification of the authentic content of a command packet, for a fresh
// one and for a persisted one alike: the operation JWT verifies, its digest is
// that of the exact Envelope bytes, its workspace and sender are the
// Envelope's, the Envelope is a command whose id is MsgID, and Subject is the
// recipient's subject. Time is not judged: an authentic packet whose deadline
// passed is still a packet, and the responder answers it with an "expired" FINAL.
func (c *Client) verifyCommandPacket(ctx context.Context, packet CommandPacket) (operationjwt.Grant, error) {
	outer, err := envelope.OpenAuthEnvelope(packet.Data)
	if err != nil {
		return operationjwt.Grant{}, err
	}
	grant, err := c.operation.Verify(ctx, outer.JWT)
	if err != nil {
		return operationjwt.Grant{}, err
	}
	if err = grant.CheckBody(outer.Value); err != nil {
		return operationjwt.Grant{}, err
	}
	in, err := envelope.Decode(outer.Value)
	if err != nil {
		return operationjwt.Grant{}, err
	}
	if err = envelope.CheckCommandShape(in.Envelope); err != nil {
		return operationjwt.Grant{}, err
	}
	workspace := in.Envelope.GetWorkspace()
	if err = grant.CheckBinding(workspace, in.Sender); err != nil {
		return operationjwt.Grant{}, err
	}
	if packet.MsgID != in.Envelope.GetId() {
		return operationjwt.Grant{}, failure.New(failure.StagePublish, failure.ClassInvalid, ReasonPacketMsgIDMismatch)
	}
	subject, err := c.mapper.RecipientSubject(ctx, workspace, in.Recipient)
	if err != nil {
		return operationjwt.Grant{}, err
	}
	if packet.Subject != subject {
		return operationjwt.Grant{}, failure.New(failure.StagePublish, failure.ClassInvalid, ReasonPacketSubjectMismatch)
	}
	return grant, nil
}

// PublishCommand publishes a packet from PrepareCommand with Nats-Msg-Id =
// Envelope.id and returns when the broker confirms it. A publish without a
// confirmation is repeated with the same bytes until the admission deadline of the
// packet, at most 10 minutes, or the end of ctx (OutcomeUnknown). The packet is
// checked as in PrepareCommand, except for time.
func (c *Client) PublishCommand(ctx context.Context, packet CommandPacket) (PublishResult, error) {
	grant, err := c.checkCommandPacket(ctx, packet)
	if err != nil {
		return notPublished(err)
	}
	return c.traceSend(ctx, packet, func(ctx context.Context) (PublishResult, error) {
		return c.publisher.Publish(ctx, packet.Subject, packet.Data, packet.MsgID, grant.Expiry)
	})
}

// SendCommand is PrepareCommand followed by PublishCommand. It is the whole of sending
// without a stored packet: the caller derives command.Id from its own operation and
// repeats the call with the same id after an Unknown or failed publish. Every call
// obtains a fresh grant; the stream stores one message per id inside its
// deduplication window (PublishResult.Duplicate).
func (c *Client) SendCommand(ctx context.Context, command *messagingv1alpha1.Envelope, opts ...CommandOption) (PublishResult, error) {
	packet, err := c.PrepareCommand(ctx, command, opts...)
	if err != nil {
		return notPublished(err)
	}
	return c.PublishCommand(ctx, packet)
}

type CommandSize struct {
	Bytes int
	Max   int64
}

func (s CommandSize) Fits() bool { return int64(s.Bytes) <= s.Max }

func (c *Client) MeasureCommand(ctx context.Context, command *messagingv1alpha1.Envelope, opts ...CommandOption) (CommandSize, error) {
	packet, err := c.PrepareCommand(ctx, command, opts...)
	if err != nil {
		return CommandSize{}, err
	}
	bytes, limit, err := c.publisher.WireSize(packet.MsgID, packet.Data)
	if err != nil {
		return CommandSize{}, err
	}
	return CommandSize{Bytes: bytes, Max: limit}, nil
}

type CommandRecovery struct {
	// Duplicate is true when the stream already held a message with this
	// Nats-Msg-Id: nothing new was stored, so there is no second delivery and no
	// new effect. Either way the command is stored. False only
	// means that THIS publish is the first storage under the dedup key within the
	// window; it does not prove that the command was never delivered or executed
	// before (the first publish may have fallen out of the window).
	Duplicate         bool
	AdmissionDeadline time.Time
}

// RecoverCommand is the idempotent republish of a command packet that its holder
// still has: it republishes exactly that packet, with the same Nats-Msg-Id, and never
// asks AuthServer for a new grant, so the command's admission deadline is never
// extended. It is not a retry of SendCommand and creates no new logical request.
//
// The deduplication window of the stream is the caller's contract: the caller
// counts it from the time of the FIRST publish attempt of the packet (a replay
// does not reset it) and calls RecoverCommand only inside it, with a ctx that ends
// inside it: a publish without a confirmation is repeated until ctx ends (at most
// 10 minutes), also past the admission deadline of the packet. Beyond the window the honest answer is
// "publication unknown" and the packet must not be republished. Core does not know the window.
//
// Anything but a stored (or deduplicated) message is an error with the
// PublishResult of PublishCommand.
func (c *Client) RecoverCommand(ctx context.Context, packet CommandPacket) (CommandRecovery, error) {
	grant, err := c.checkCommandPacket(ctx, packet)
	if err != nil {
		return CommandRecovery{}, err
	}
	res, err := c.publisher.Publish(ctx, packet.Subject, packet.Data, packet.MsgID, time.Time{})
	if err != nil {
		return CommandRecovery{}, err
	}
	return CommandRecovery{Duplicate: res.Duplicate, AdmissionDeadline: grant.Expiry}, nil
}
