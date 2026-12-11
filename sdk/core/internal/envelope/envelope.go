package envelope

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/addressing"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/replyjwt"
)

const AnyTypeURL = "type.googleapis.com/egregon.messaging.v1alpha1.Envelope"

const (
	ReasonNilEnvelope           = "nil_envelope"
	ReasonEmptyID               = "empty_id"
	ReasonEmptyWorkspace        = "empty_workspace"
	ReasonEmptyVerb             = "empty_verb"
	ReasonEmptyInReplyTo        = "empty_in_reply_to"
	ReasonBadResourceBinding    = "bad_resource_binding"
	ReasonMissingPayload        = "missing_payload"
	ReasonMarshalFailed         = "marshal_failed"
	ReasonMalformedWire         = "malformed_wire"
	ReasonUnknownFields         = "unknown_fields"
	ReasonEmptyJWT              = "empty_jwt"
	ReasonMissingMessage        = "missing_message"
	ReasonWrongAnyType          = "wrong_any_type"
	ReasonUnexpectedPayloadType = "unexpected_payload_type"
	ReasonNotAReply             = "not_a_reply"
	ReasonReplyMismatch         = "reply_mismatch"
	ReasonBadReplyInfo          = "bad_reply_info"
	ReasonUnexpectedReplyInfo   = "unexpected_reply_info"
	ReasonMissingReplyInfo      = "missing_reply_info"
	ReasonUnexpectedMaxDelivery = "unexpected_max_deliveries"

	ReasonInvalidPayloadTypes      = "invalid_payload_types"
	ReasonReplyRecipientWithoutUID = "reply_recipient_without_uid"
	ReasonInvalidKnownLookup       = "invalid_known_request_lookup"

	ReasonMissingCorrelation       = "missing_correlation"
	ReasonUnknownCorrelation       = "unknown_correlation"
	ReasonRequestLookupUnavailable = "request_lookup_unavailable"
	ReasonInvalidKnownRequest      = "invalid_known_request"
)

type Outbound struct {
	Envelope  *messagingv1alpha1.Envelope
	Wire      []byte
	Sender    addressing.Identity
	Recipient addressing.Identity
}

func invalid(reason string) error {
	return failure.New(failure.StageValidate, failure.ClassInvalid, reason)
}

func reclassify(err error, stage failure.Stage, class failure.Class) error {
	reason := "unclassified_error"
	if e, ok := failure.As(err); ok {
		reason = e.Reason
	}
	return failure.New(stage, class, reason)
}

func validate(env *messagingv1alpha1.Envelope) (sender, recipient addressing.Identity, err error) {
	if env == nil {
		return sender, recipient, invalid(ReasonNilEnvelope)
	}
	if hasUnknown(env.ProtoReflect()) {
		return sender, recipient, invalid(ReasonUnknownFields)
	}
	switch {
	case !addressing.NonBlank(env.GetId()):
		return sender, recipient, invalid(ReasonEmptyID)
	case !addressing.NonBlank(env.GetWorkspace()):
		return sender, recipient, invalid(ReasonEmptyWorkspace)
	case !addressing.NonBlank(env.GetVerb()):
		return sender, recipient, invalid(ReasonEmptyVerb)
	}
	if sender, err = addressing.IdentityOf(env.GetSender()); err != nil {
		return sender, recipient, reclassify(err, failure.StageValidate, failure.ClassInvalid)
	}
	if recipient, err = addressing.IdentityOf(env.GetRecipient()); err != nil {
		return sender, recipient, reclassify(err, failure.StageValidate, failure.ClassInvalid)
	}
	for key, ref := range env.GetResources() {
		if !addressing.NonBlank(key) || !validResourceBinding(ref, env.GetRecipient(), env.GetVerb()) {
			return sender, recipient, invalid(ReasonBadResourceBinding)
		}
	}
	if payload := env.GetPayload(); payload == nil || !addressing.NonBlank(payload.GetTypeUrl()) {
		return sender, recipient, invalid(ReasonMissingPayload)
	}
	if env.InReplyTo != nil && !addressing.NonBlank(env.GetInReplyTo()) {
		return sender, recipient, invalid(ReasonEmptyInReplyTo)
	}
	if info := env.GetReply(); info != nil && !validReplyInfo(info) {
		return sender, recipient, invalid(ReasonBadReplyInfo)
	}
	return sender, recipient, nil
}

func validReplyInfo(info *messagingv1alpha1.ReplyInfo) bool {
	kind := info.GetKind()
	return info.GetAttempt() >= 1 && info.GetSequence() >= 1 &&
		(kind == messagingv1alpha1.ReplyInfo_PROGRESS || kind == messagingv1alpha1.ReplyInfo_FINAL)
}

func validResourceBinding(ref *messagingv1alpha1.ResourceRef, recipient *messagingv1alpha1.Address, verb string) bool {
	switch r := ref.GetRef().(type) {
	case *messagingv1alpha1.ResourceRef_Secret:
		return addressing.NonBlank(r.Secret.GetNamespace()) && addressing.NonBlank(r.Secret.GetName())
	case *messagingv1alpha1.ResourceRef_MemoryProjection:
		m := r.MemoryProjection
		return addressing.NonBlank(m.GetNamespace()) && addressing.NonBlank(m.GetName()) && addressing.NonBlank(m.GetUid())
	case *messagingv1alpha1.ResourceRef_ReflectProfile:
		p := r.ReflectProfile
		if p.GetUid() == "" && messagingv1alpha1.AllowsUnpinnedReflectProfile(recipient, verb) {
			return addressing.NonBlank(p.GetNamespace()) && addressing.NonBlank(p.GetName())
		}
		return addressing.NonBlank(p.GetNamespace()) && addressing.NonBlank(p.GetName()) && addressing.NonBlank(p.GetUid())
	case *messagingv1alpha1.ResourceRef_TemplateRun:
		t := r.TemplateRun
		return addressing.NonBlank(t.GetNamespace()) && addressing.NonBlank(t.GetName()) && t.GetUid() == ""
	case *messagingv1alpha1.ResourceRef_ClusterTemplateRun:
		t := r.ClusterTemplateRun
		return addressing.NonBlank(t.GetName()) && t.GetUid() == ""
	}
	return false
}

func hasUnknown(m protoreflect.Message) bool {
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					found = hasUnknown(mv.Message())
					return !found
				})
			}
		case fd.IsList():
			if fd.Message() != nil {
				for i := 0; i < v.List().Len() && !found; i++ {
					found = hasUnknown(v.List().Get(i).Message())
				}
			}
		case fd.Message() != nil:
			found = hasUnknown(v.Message())
		}
		return !found
	})
	return found
}

func marshal(m proto.Message) ([]byte, error) {
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		return nil, invalid(ReasonMarshalFailed)
	}
	return wire, nil
}

func PrepareCommand(in *messagingv1alpha1.Envelope, maxDeliveries uint32) (Outbound, error) {
	if in == nil {
		return Outbound{}, invalid(ReasonNilEnvelope)
	}
	if in.GetReply() != nil {
		return Outbound{}, invalid(ReasonUnexpectedReplyInfo)
	}
	if in.GetMaxDeliveries() != 0 || maxDeliveries == 0 {
		return Outbound{}, invalid(ReasonUnexpectedMaxDelivery)
	}
	env := proto.Clone(in).(*messagingv1alpha1.Envelope)
	env.MaxDeliveries = maxDeliveries
	sender, recipient, err := validate(env)
	if err != nil {
		return Outbound{}, err
	}
	wire, err := marshal(env)
	if err != nil {
		return Outbound{}, err
	}
	return Outbound{Envelope: env, Wire: wire, Sender: sender, Recipient: recipient}, nil
}

func PrepareReply(request *messagingv1alpha1.Envelope, payload *anypb.Any, info *messagingv1alpha1.ReplyInfo) (Outbound, error) {
	if request == nil {
		return Outbound{}, failure.New(failure.StageReply, failure.ClassInvalid, ReasonNilEnvelope)
	}
	if payload == nil {
		return Outbound{}, failure.New(failure.StageReply, failure.ClassInvalid, ReasonMissingPayload)
	}
	if info == nil || !validReplyInfo(info) {
		return Outbound{}, failure.New(failure.StageReply, failure.ClassInvalid, ReasonBadReplyInfo)
	}
	if !addressing.NonBlank(request.GetId()) {
		return Outbound{}, failure.New(failure.StageReply, failure.ClassInvalid, ReasonEmptyID)
	}
	requestID := request.GetId()
	env := &messagingv1alpha1.Envelope{
		Id:        ReplyID(requestID, info),
		Workspace: request.GetWorkspace(),
		Sender:    proto.Clone(request.GetRecipient()).(*messagingv1alpha1.Address),
		Recipient: proto.Clone(request.GetSender()).(*messagingv1alpha1.Address),
		Verb:      request.GetVerb(),
		Payload:   proto.Clone(payload).(*anypb.Any),
		InReplyTo: &requestID,
		Reply:     proto.Clone(info).(*messagingv1alpha1.ReplyInfo),
	}
	sender, recipient, err := validate(env)
	if err != nil {
		return Outbound{}, reclassify(err, failure.StageReply, failure.ClassInvalid)
	}
	wire, err := marshal(env)
	if err != nil {
		return Outbound{}, reclassify(err, failure.StageReply, failure.ClassInvalid)
	}
	return Outbound{Envelope: env, Wire: wire, Sender: sender, Recipient: recipient}, nil
}

// ReplyID derives the reply id from the request id and ReplyInfo so that the same answer published again is the same message
// to the stream (Nats-Msg-Id). A FINAL id does not depend on attempt or sequence, so a later delivery that answers again is
// deduplicated against an earlier stored FINAL.
func ReplyID(requestID string, info *messagingv1alpha1.ReplyInfo) string {
	var name string
	if info.GetKind() == messagingv1alpha1.ReplyInfo_FINAL {
		name = fmt.Sprintf("egregon.reply.v1\x00%d:%s\x00final", len(requestID), requestID)
	} else {
		name = fmt.Sprintf("egregon.reply.v1\x00%d:%s\x00progress\x00%d\x00%d", len(requestID), requestID, info.GetAttempt(), info.GetSequence())
	}
	sum := sha256.Sum256([]byte(name))
	b := sum[:16]
	b[6] = b[6]&0x0f | 0x50
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func Seal(jwt string, value []byte) ([]byte, error) {
	if jwt == "" {
		return nil, failure.New(failure.StagePublish, failure.ClassInvalid, ReasonEmptyJWT)
	}
	if len(value) == 0 {
		return nil, failure.New(failure.StagePublish, failure.ClassInvalid, ReasonMissingMessage)
	}
	wire, err := marshal(&messagingv1alpha1.AuthEnvelope{
		Jwt:     jwt,
		Message: &anypb.Any{TypeUrl: AnyTypeURL, Value: value},
	})
	if err != nil {
		return nil, reclassify(err, failure.StagePublish, failure.ClassInvalid)
	}
	return wire, nil
}

type Outer struct {
	JWT   string
	Value []byte
}

func rejected(reason string) error {
	return failure.New(failure.StageRead, failure.ClassRejected, reason)
}

func OpenAuthEnvelope(data []byte) (Outer, error) {
	auth := &messagingv1alpha1.AuthEnvelope{}
	if err := proto.Unmarshal(data, auth); err != nil {
		return Outer{}, rejected(ReasonMalformedWire)
	}
	switch {
	case hasUnknown(auth.ProtoReflect()):
		return Outer{}, rejected(ReasonUnknownFields)
	case auth.GetJwt() == "":
		return Outer{}, rejected(ReasonEmptyJWT)
	case auth.GetMessage() == nil:
		return Outer{}, rejected(ReasonMissingMessage)
	case auth.GetMessage().GetTypeUrl() != AnyTypeURL:
		return Outer{}, rejected(ReasonWrongAnyType)
	}
	return Outer{JWT: auth.GetJwt(), Value: auth.GetMessage().GetValue()}, nil
}

type Inbound struct {
	Envelope  *messagingv1alpha1.Envelope
	Sender    addressing.Identity
	Recipient addressing.Identity
}

// Envelope.resources is field 6; its entries are synthetic map-entry messages
// with key = 1 and value = 2.
const (
	resourcesField  protoreflect.FieldNumber = 6
	entryKeyField   protoreflect.FieldNumber = 1
	entryValueField protoreflect.FieldNumber = 2
)

// Go protobuf v1.36.12 drops unknown fields inside the synthetic map entry of Envelope.resources (field 6) while unmarshalling,
// and GetUnknown does not show them. Decode therefore runs a raw-wire guard over value with protowire: every entry of field 6
// may contain only key = 1 and value = 2 with wire type bytes.
func Decode(value []byte) (Inbound, error) {
	env := &messagingv1alpha1.Envelope{}
	if err := proto.Unmarshal(value, env); err != nil {
		return Inbound{}, rejected(ReasonMalformedWire)
	}
	if err := guardResourceEntries(value); err != nil {
		return Inbound{}, err
	}
	sender, recipient, err := validate(env)
	if err != nil {
		return Inbound{}, reclassify(err, failure.StageRead, failure.ClassRejected)
	}
	return Inbound{Envelope: env, Sender: sender, Recipient: recipient}, nil
}

func Encode(env *messagingv1alpha1.Envelope) ([]byte, error) {
	return marshal(env)
}

// DecodeRecordedRequest failures are ClassInvalid at StageReply because the bytes come from the caller's own record, not from the wire.
func DecodeRecordedRequest(value []byte) (*messagingv1alpha1.Envelope, error) {
	in, err := Decode(value)
	if err == nil {
		err = CheckCommandShape(in.Envelope)
	}
	if err != nil {
		return nil, reclassify(err, failure.StageReply, failure.ClassInvalid)
	}
	return in.Envelope, nil
}

func guardResourceEntries(value []byte) error {
	for len(value) > 0 {
		num, typ, n := protowire.ConsumeTag(value)
		if n < 0 {
			return rejected(ReasonMalformedWire)
		}
		value = value[n:]
		if num != resourcesField {
			if n = protowire.ConsumeFieldValue(num, typ, value); n < 0 {
				return rejected(ReasonMalformedWire)
			}
			value = value[n:]
			continue
		}
		if typ != protowire.BytesType {
			return rejected(ReasonUnknownFields)
		}
		entry, n := protowire.ConsumeBytes(value)
		if n < 0 {
			return rejected(ReasonMalformedWire)
		}
		value = value[n:]
		if err := guardEntry(entry); err != nil {
			return err
		}
	}
	return nil
}

func guardEntry(entry []byte) error {
	for len(entry) > 0 {
		num, typ, n := protowire.ConsumeTag(entry)
		if n < 0 {
			return rejected(ReasonMalformedWire)
		}
		entry = entry[n:]
		if (num != entryKeyField && num != entryValueField) || typ != protowire.BytesType {
			return rejected(ReasonUnknownFields)
		}
		field, n := protowire.ConsumeBytes(entry)
		if n < 0 {
			return rejected(ReasonMalformedWire)
		}
		entry = entry[n:]
		if num == entryKeyField && !utf8.Valid(field) {
			return rejected(ReasonMalformedWire)
		}
	}
	return nil
}

func ValidateAllowedTypes(allowed []string) error {
	if len(allowed) == 0 || slices.ContainsFunc(allowed, func(s string) bool { return !addressing.NonBlank(s) }) {
		return failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidPayloadTypes)
	}
	return nil
}

func CheckPayloadType(env *messagingv1alpha1.Envelope, allowed []string) error {
	if env.GetPayload() == nil || !slices.Contains(allowed, env.GetPayload().GetTypeUrl()) {
		return failure.New(failure.StageAdmit, failure.ClassRejected, ReasonUnexpectedPayloadType)
	}
	return nil
}

// CheckCommandShape: the message role is selected by the reader, never by the packet.
func CheckCommandShape(env *messagingv1alpha1.Envelope) error {
	if env.GetReply() != nil {
		return failure.New(failure.StageAdmit, failure.ClassRejected, ReasonUnexpectedReplyInfo)
	}
	return nil
}

var DeliveryFailureTypeURL = "type.googleapis.com/" + string((&messagingv1alpha1.DeliveryFailure{}).ProtoReflect().Descriptor().FullName())

func CheckReplyPayloadType(known KnownRequest, reply *messagingv1alpha1.Envelope) error {
	return CheckReplyPayloadTypes(known.ProgressTypeURLs, known.FinalTypeURLs, reply)
}

func CheckReplyPayloadTypes(progress, final []string, reply *messagingv1alpha1.Envelope) error {
	var allowed []string
	switch reply.GetReply().GetKind() {
	case messagingv1alpha1.ReplyInfo_PROGRESS:
		allowed = progress
	case messagingv1alpha1.ReplyInfo_FINAL:
		allowed = append(slices.Clone(final), DeliveryFailureTypeURL)
	}
	return CheckPayloadType(reply, allowed)
}

func checkReplyShape(reply *messagingv1alpha1.Envelope) error {
	switch {
	case reply.GetReply() == nil:
		return failure.New(failure.StageReply, failure.ClassRejected, ReasonMissingReplyInfo)
	case reply.GetMaxDeliveries() != 0:
		return failure.New(failure.StageReply, failure.ClassRejected, ReasonUnexpectedMaxDelivery)
	case len(reply.GetResources()) != 0:
		return failure.New(failure.StageReply, failure.ClassRejected, ReasonReplyMismatch)
	}
	return nil
}

func CheckUncorrelatedReply(reply *messagingv1alpha1.Envelope) error {
	if reply.InReplyTo == nil {
		return failure.New(failure.StageReply, failure.ClassRejected, ReasonMissingCorrelation)
	}
	if err := checkReplyShape(reply); err != nil {
		return err
	}
	recipient, err := addressing.IdentityOf(reply.GetRecipient())
	if err != nil {
		return reclassify(err, failure.StageReply, failure.ClassRejected)
	}
	if recipient.UID == "" {
		return failure.New(failure.StageReply, failure.ClassRejected, ReasonReplyRecipientWithoutUID)
	}
	return nil
}

func ValidateReplyTypeSets(progress, final []string) error {
	if err := ValidateAllowedTypes(final); err != nil {
		return err
	}
	if !allNonBlank(progress) {
		return failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidPayloadTypes)
	}
	return nil
}

func CheckReplyOf(request, reply *messagingv1alpha1.Envelope) error {
	unusable := failure.New(failure.StageReply, failure.ClassProtocol, ReasonInvalidKnownRequest)
	requestSender, err := addressing.IdentityOf(request.GetSender())
	if err != nil {
		return unusable
	}
	requestRecipient, err := addressing.IdentityOf(request.GetRecipient())
	if err != nil {
		return unusable
	}
	if reply.InReplyTo == nil || reply.GetInReplyTo() != request.GetId() {
		return failure.New(failure.StageReply, failure.ClassRejected, ReasonNotAReply)
	}
	if err = checkReplyShape(reply); err != nil {
		return err
	}
	mismatch := failure.New(failure.StageReply, failure.ClassRejected, ReasonReplyMismatch)
	if reply.GetWorkspace() != request.GetWorkspace() {
		return mismatch
	}
	replySender, err := addressing.IdentityOf(reply.GetSender())
	if err != nil {
		return reclassify(err, failure.StageReply, failure.ClassRejected)
	}
	replyRecipient, err := addressing.IdentityOf(reply.GetRecipient())
	if err != nil {
		return reclassify(err, failure.StageReply, failure.ClassRejected)
	}
	if replySender != requestRecipient || replyRecipient != requestSender {
		return mismatch
	}
	return nil
}

// KnownRequest is trusted state of a call the caller made earlier. Nothing in it
// is taken from the received packet.
type KnownRequest struct {
	Request          *messagingv1alpha1.Envelope
	Responder        replyjwt.Responder
	ProgressTypeURLs []string
	FinalTypeURLs    []string
}

type RequestFacts struct {
	ID, Workspace, Verb string
	PayloadTypeURL      string
	Sender, Recipient   *messagingv1alpha1.Address
	Responder           replyjwt.Responder
	ProgressTypeURLs    []string
	FinalTypeURLs       []string
}

// NewKnownRequest builds a KnownRequest whose Request is a shell carrying only the facts reply verification reads; it is not a command that can be sent.
func NewKnownRequest(f RequestFacts) (KnownRequest, error) {
	shell := &messagingv1alpha1.Envelope{
		Id: f.ID, Workspace: f.Workspace, Verb: f.Verb, Sender: f.Sender, Recipient: f.Recipient,
		Payload: &anypb.Any{TypeUrl: f.PayloadTypeURL},
	}
	if _, _, err := validate(shell); err != nil {
		return KnownRequest{}, err
	}
	if len(f.FinalTypeURLs) == 0 || !allNonBlank(f.ProgressTypeURLs) || !allNonBlank(f.FinalTypeURLs) {
		return KnownRequest{}, failure.New(failure.StageReply, failure.ClassInvalid, ReasonInvalidKnownRequest)
	}
	if err := f.Responder.Validate(); err != nil {
		return KnownRequest{}, err
	}
	return KnownRequest{
		Request: shell, Responder: f.Responder,
		ProgressTypeURLs: slices.Clone(f.ProgressTypeURLs), FinalTypeURLs: slices.Clone(f.FinalTypeURLs),
	}, nil
}

var ErrUnknownRequest = errors.New("egregon core: request is not known")

// KnownRequestLookup is caller-owned. correlationHint is the received packet's unverified in_reply_to, used only to find the call; it
// never selects a verifier, a policy or an expectation. Any error other than ErrUnknownRequest means the caller's store is unavailable.
type KnownRequestLookup interface {
	KnownRequest(ctx context.Context, correlationHint string) (KnownRequest, error)
}

func ResolveKnownRequest(ctx context.Context, lookup KnownRequestLookup, correlationHint string) (KnownRequest, error) {
	if lookup == nil {
		return KnownRequest{}, failure.New(failure.StageReply, failure.ClassConfig, ReasonInvalidKnownLookup)
	}
	if !addressing.NonBlank(correlationHint) {
		return KnownRequest{}, failure.New(failure.StageReply, failure.ClassRejected, ReasonMissingCorrelation)
	}
	known, err := lookup.KnownRequest(ctx, correlationHint)
	if err != nil {
		if errors.Is(err, ErrUnknownRequest) {
			return KnownRequest{}, failure.Wrap(failure.StageReply, failure.ClassRejected, ReasonUnknownCorrelation, err)
		}
		return KnownRequest{}, failure.Wrap(failure.StageReply, failure.ClassUnavailable, ReasonRequestLookupUnavailable, err)
	}
	unusable := failure.New(failure.StageReply, failure.ClassProtocol, ReasonInvalidKnownRequest)
	if _, _, err := validate(known.Request); err != nil {
		return KnownRequest{}, unusable
	}
	if known.Request.GetId() != correlationHint || known.Request.GetReply() != nil ||
		len(known.FinalTypeURLs) == 0 || !allNonBlank(known.ProgressTypeURLs) || !allNonBlank(known.FinalTypeURLs) {
		return KnownRequest{}, unusable
	}
	if err := known.Responder.Validate(); err != nil {
		return KnownRequest{}, failure.Wrap(failure.StageReply, failure.ClassProtocol, ReasonInvalidKnownRequest, err)
	}
	known.Request = proto.Clone(known.Request).(*messagingv1alpha1.Envelope)
	known.ProgressTypeURLs = slices.Clone(known.ProgressTypeURLs)
	known.FinalTypeURLs = slices.Clone(known.FinalTypeURLs)
	return known, nil
}

func allNonBlank(values []string) bool {
	return !slices.ContainsFunc(values, func(s string) bool { return !addressing.NonBlank(s) })
}

func ValidateKnownRequestLookup(lookup KnownRequestLookup) error {
	if lookup == nil {
		return failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidKnownLookup)
	}
	return nil
}
