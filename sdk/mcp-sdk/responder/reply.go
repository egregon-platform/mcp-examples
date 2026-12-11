package responder

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/zefir01/ai-platform/services/egregon/core"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/internal/abi"
)

type deliveryReply struct {
	r       *Responder
	session *core.ReplySession
	// packet is the FINAL once it is prepared. A session prepares a FINAL once, so a later publishFinal of the same
	// delivery publishes this packet and ignores its payload argument.
	packet   core.ReplyPacket
	prepared bool
}

func (r *Responder) newDeliveryReply(request core.VerifiedRequest) (*deliveryReply, error) {
	session, err := r.client.NewReplySession(request)
	if err != nil {
		return nil, err
	}
	return &deliveryReply{r: r, session: session}, nil
}

// progress publishes one PROGRESS reply (a progress notification or the initial acceptance). It is informational: one
// attempt, no retry, and the handler is told when it was not delivered.
func (d *deliveryReply) progress(ctx context.Context, reply ProgressReply) error {
	var payload *anypb.Any
	var err error
	switch reply.Kind {
	case ProgressNotification:
		payload, err = abi.ProgressPayload(reply.JSON)
	case InitialAcceptance:
		payload, err = abi.ResultPayload(reply.JSON)
	default:
		err = fmt.Errorf("unknown progress kind %d", reply.Kind)
	}
	if err != nil {
		return fmt.Errorf("responder: progress payload: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, d.r.policy.ReplyTimeout)
	defer cancel()
	result, err := d.session.Progress(ctx, payload)
	if err != nil {
		return fmt.Errorf("responder: progress reply (publish outcome %d) was not delivered: %w", result.Outcome, err)
	}
	return nil
}

type finalState uint8

const (
	finalPublished finalState = iota + 1
	// finalNotStored: nothing of the reply is stored, the effect has not happened, and no publish had an unknown
	// outcome, so the whole command can be tried again by redelivery.
	finalNotStored
	// finalUnconfirmed: the FINAL is not confirmed stored within the bounded tries, although a retry of the whole
	// command is not safe: the effect happened, or a publish had an unknown outcome.
	finalUnconfirmed
)

type finalResult struct {
	state   finalState
	publish core.PublishOutcome
	// duplicate is the PubAck.Duplicate of the confirming publish: the stream already held a FINAL under this reply id,
	// which need not be the bytes of this delivery's reply.
	duplicate bool
}

func replyPause(try int) time.Duration { return time.Duration(200<<(try-1)) * time.Millisecond }

// publishFinal gets the FINAL reply into the stream. The reply is prepared once (its bytes and id are fixed), and
// every further try publishes that same packet, so a try after an unknown outcome is deduplicated by the stream; a
// packet whose token has aged is re-authenticated (ReissueReplyToken) without changing the reply. Tries are bounded
// by Policy.ReplyAttempts, with a growing pause, and the handler is never run again.
//
// When the command had no effect and nothing was published with an unknown outcome, the first failure ends the
// tries with finalNotStored; the caller decides how long to keep the delivery and calls publishFinal again.
func (d *deliveryReply) publishFinal(payload *anypb.Any, effect bool) finalResult {
	r := d.r
	attempts := r.policy.ReplyAttempts
	packet, prepared := d.packet, d.prepared
	defer func() { d.packet, d.prepared = packet, prepared }()
	var unknown bool
	last := core.OutcomeNotPublished
	for i := range attempts {
		if i > 0 {
			if err := sleepCtx(context.WithoutCancel(r.ctx), replyPause(i)); err != nil {
				break
			}
		}
		retriable := effect || unknown
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), r.policy.ReplyTimeout)
		var err error
		switch {
		case !prepared:
			packet, err = d.session.PrepareFinal(ctx, payload)
			prepared = err == nil
		case r.tokenAged(packet):
			var fresh core.ReplyPacket
			if fresh, err = r.client.ReissueReplyToken(ctx, packet); err == nil {
				packet = fresh
			}
		}
		if err != nil {
			cancel()
			r.log.Warn("the reply token could not be obtained", "attempt", i+1, "of", attempts, "error", err.Error())
			if !retriable {
				return finalResult{state: finalNotStored, publish: core.OutcomeNotPublished}
			}
			continue
		}
		result, err := r.client.PublishReply(ctx, packet)
		cancel()
		switch result.Outcome {
		case core.OutcomePublished:
			return finalResult{state: finalPublished, publish: core.OutcomePublished, duplicate: result.Duplicate}
		case core.OutcomeUnknown:
			unknown, last = true, core.OutcomeUnknown
			r.log.Warn("reply publish outcome unknown; the same reply is published again", "attempt", i+1, "of", attempts, "error", errString(err))
		default:
			r.log.Warn("reply was not published", "attempt", i+1, "of", attempts, "error", errString(err))
			if !retriable {
				return finalResult{state: finalNotStored, publish: core.OutcomeNotPublished}
			}
		}
	}
	if unknown {
		last = core.OutcomeUnknown
	}
	return finalResult{state: finalUnconfirmed, publish: last}
}

// tokenAged reports that the reply token of the packet may expire before a publish that starts now is stored. A
// reply is accepted only if it is stored while its token is valid, so a publish that the stream does not deduplicate
// needs a token with room for Policy.ReplyTimeout. A token whose expiry cannot be read counts as aged.
func (r *Responder) tokenAged(packet core.ReplyPacket) bool {
	expiry, ok := replyTokenExpiry(packet)
	return !ok || !r.pool.now().Add(r.policy.ReplyTimeout).Before(expiry)
}

// replyTokenExpiry reads the standard exp claim of the reply JWT in the packet; the claims of a JWT are not secret and
// the profile fixes exp as a NumericDate. The signature is not checked here.
func replyTokenExpiry(packet core.ReplyPacket) (time.Time, bool) {
	var outer messagingv1alpha1.AuthEnvelope
	if proto.Unmarshal(packet.Data, &outer) != nil {
		return time.Time{}, false
	}
	parts := strings.Split(outer.GetJwt(), ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		Exp float64 `json:"exp"`
	}
	if json.Unmarshal(raw, &claims) != nil || claims.Exp <= 0 {
		return time.Time{}, false
	}
	sec := int64(claims.Exp)
	return time.Unix(sec, int64((claims.Exp-float64(sec))*1e9)), true
}
