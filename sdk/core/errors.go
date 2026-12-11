package core

import (
	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/envelope"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/publish"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/replyjwt"
)

// Error is the only error type core returns for its own failures. Stage and
// Class are machine-readable; Reason is a stable snake_case code. None of them,
// nor Error(), contains a credential, a JWT or payload bytes.
type Error = failure.Error

type Stage = failure.Stage

type Class = failure.Class

const (
	StageConfig   = failure.StageConfig
	StageValidate = failure.StageValidate
	StageAddress  = failure.StageAddress
	StageIssue    = failure.StageIssue
	StageToken    = failure.StageToken
	StageGrant    = failure.StageGrant
	StageKeys     = failure.StageKeys
	StagePublish  = failure.StagePublish
	StageConsumer = failure.StageConsumer
	StageRead     = failure.StageRead
	StageAdmit    = failure.StageAdmit
	StageReply    = failure.StageReply
	StageStart    = failure.StageStart
)

const (
	ClassConfig         = failure.ClassConfig
	ClassInvalid        = failure.ClassInvalid
	ClassRejected       = failure.ClassRejected
	ClassUnavailable    = failure.ClassUnavailable
	ClassProtocol       = failure.ClassProtocol
	ClassUnknownOutcome = failure.ClassUnknownOutcome
	ClassClosed         = failure.ClassClosed
)

const (
	ReasonAuthServerNotConfigured   = "authserver_not_configured"
	ReasonReplyTrustNotConfigured   = "reply_trust_not_configured"
	ReasonStreamMaxAgeNotConfigured = "stream_max_age_not_configured"
)

const (
	ReasonPacketMsgIDMismatch    = "packet_msg_id_mismatch"
	ReasonPacketSubjectMismatch  = "packet_subject_mismatch"
	ReasonPacketDeadlineMismatch = "packet_deadline_mismatch"
)

// ReasonPayloadTooLarge (ClassInvalid, OutcomeNotPublished): the NATS client refused the message locally because the
// wire message exceeds the connection's max payload; nothing was written to the connection by this attempt. The cause
// (nats.ErrMaxPayload) stays reachable through errors.Is. It says nothing about an earlier attempt of the same packet.
const ReasonPayloadTooLarge = publish.ReasonPayloadTooLarge

const (
	ReasonUntrustedDelivery = "untrusted_delivery"
	ReasonRedeliveryLimit   = "redelivery_limit"
)

const (
	ReasonMissingCorrelation = envelope.ReasonMissingCorrelation
	ReasonUnknownCorrelation = envelope.ReasonUnknownCorrelation
	ReasonResponderMismatch  = replyjwt.ReasonResponderMismatch
)

const (
	ReasonUnknownRecipient         = addressing.ReasonUnknownRecipient
	ReasonRecipientUnavailable     = addressing.ReasonRecipientUnavailable
	ReasonUIDMismatch              = addressing.ReasonUIDMismatch
	ReasonReplyRecipientWithoutUID = envelope.ReasonReplyRecipientWithoutUID
	ReasonOutOfScope               = addressing.ReasonOutOfScope
	ReasonUnexpectedPayloadType    = envelope.ReasonUnexpectedPayloadType
	ReasonMissingReplyInfo         = envelope.ReasonMissingReplyInfo
	ReasonReplyMismatch            = envelope.ReasonReplyMismatch
	ReasonUnexpectedMaxDeliveries  = envelope.ReasonUnexpectedMaxDelivery
)
