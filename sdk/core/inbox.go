package core

import (
	"context"
	"slices"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/envelope"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsconsumer"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jws"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/replyjwt"
)

// InboxReceiveConfig is the trusted configuration of an inbox reader: the command
// and the reply configuration it applies to the two kinds of packet on one
// subject. The Pull options of Commands and Replies are ignored; Pull is the
// reader's own.
type InboxReceiveConfig struct {
	Commands CommandReceiveConfig
	Replies  ReplyReceiveConfig
	Pull     []jetstream.PullMessagesOpt
}

// InboxReader reads one consumer that carries both kinds of packet an addressee
// receives on its subject: commands sent to it and replies to the requests it
// made. Each packet is verified by the verifier of its own kind and returned once.
// It never acknowledges.
type InboxReader struct {
	commands *CommandReader
	replies  *ReplyReader
	pull     *jsconsumer.Pull
}

// Inbox starts an inbox reader. An addressee that receives only commands uses
// Commands. The reader's configuration is the owner's; the packet's token typ
// only selects which of the two verifiers reads it, and that verifier checks typ
// itself.
func (c *Consumer) Inbox(cfg InboxReceiveConfig) (*InboxReader, error) {
	if c.client.reply == nil {
		return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonReplyTrustNotConfigured)
	}
	if err := addressing.ValidateLookup(cfg.Commands.Recipients); err != nil {
		return nil, err
	}
	if err := envelope.ValidateAllowedTypes(cfg.Commands.PayloadTypes); err != nil {
		return nil, err
	}
	if err := envelope.ValidateKnownRequestLookup(cfg.Replies.Requests); err != nil {
		return nil, err
	}
	cfg.Commands.PayloadTypes = slices.Clone(cfg.Commands.PayloadTypes)
	pull, err := c.handle.Open(cfg.Pull...)
	if err != nil {
		return nil, err
	}
	return &InboxReader{
		commands: &CommandReader{consumer: c, cfg: cfg.Commands, pull: pull},
		replies:  &ReplyReader{consumer: c, cfg: cfg.Replies, pull: pull},
		pull:     pull,
	}, nil
}

type InboxDelivery struct {
	command *CommandDelivery
	reply   *ReplyDelivery
}

func (d InboxDelivery) Command() (CommandDelivery, bool) {
	if d.command == nil {
		return CommandDelivery{}, false
	}
	return *d.command, true
}

func (d InboxDelivery) Reply() (ReplyDelivery, bool) {
	if d.reply == nil {
		return ReplyDelivery{}, false
	}
	return *d.reply, true
}

// Next has the same error contract as CommandReader.Next. A packet whose token
// header says it is a reply takes the reply verifier; everything else, a packet
// that is neither kind or cannot be decoded included, takes the command verifier,
// which refuses it.
func (r *InboxReader) Next(ctx context.Context) (InboxDelivery, error) {
	msg, err := r.pull.Next(ctx)
	if err != nil {
		return InboxDelivery{}, err
	}
	if isReplyPacket(msg.Data()) {
		delivery := r.replies.verify(ctx, msg)
		delivery.uncorrelated = &uncorrelatedVerification{reader: r.replies, msg: msg}
		return InboxDelivery{reply: &delivery}, nil
	}
	delivery := r.commands.verify(ctx, msg)
	r.commands.consumer.client.emitDelivery(ctx, delivery)
	return InboxDelivery{command: &delivery}, nil
}

// isReplyPacket is the choice of verifier, made from unverified text: it
// grants nothing.
func isReplyPacket(data []byte) bool {
	outer, err := envelope.OpenAuthEnvelope(data)
	if err != nil {
		return false
	}
	typ, err := jws.UnverifiedType(outer.JWT)
	return err == nil && typ == replyjwt.Type
}

func (r *InboxReader) Stop()  { r.pull.Stop() }
func (r *InboxReader) Drain() { r.pull.Drain() }
