package addressing

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
)

const (
	ReasonInvalidAdvisoryEvent    = "invalid_advisory_event"
	ReasonInvalidConsumerName     = "invalid_advisory_consumer"
	ReasonInvalidStreamName       = "invalid_stream_name"
	ReasonNotAnAdvisorySubject    = "not_an_advisory_subject"
	ReasonAdvisoryBodyMismatch    = "advisory_body_mismatch"
	ReasonMalformedAdvisoryBody   = "malformed_advisory_body"
	subjectAdvisory               = "advisory"
	consumerNameSeparator         = "_"
	jetStreamAdvisoryConsumerRoot = "$JS.EVENT.ADVISORY.CONSUMER"
)

type AdvisoryEvent string

const (
	AdvisoryMsgTerminated   AdvisoryEvent = "MSG_TERMINATED"
	AdvisoryConsumerDeleted AdvisoryEvent = "DELETED"
)

func (e AdvisoryEvent) valid() bool {
	return e == AdvisoryMsgTerminated || e == AdvisoryConsumerDeleted
}

// Advisory is a native consumer advisory read back from the instance stream.
// Everything in it is the broker's account of the event, not a responder's
// statement: whoever builds an error from it builds it as the client.
type Advisory struct {
	Event          AdvisoryEvent
	ConsumerTokens []string
	Stream         string
	Consumer       string
	Deliveries     uint64
	Reason         string
}

type AdvisoryCapture struct {
	Subjects []string
	// TransformSource and TransformDestination are the stream's one subject
	// transform: every captured advisory is stored under
	// egregon.<instance>.advisory.<EVENT>.<consumer name split at '_'>.
	TransformSource      string
	TransformDestination string
}

func (s Subjects) AdvisoryCapture(stream string) (AdvisoryCapture, error) {
	if !plainToken(stream) {
		return AdvisoryCapture{}, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonInvalidStreamName)
	}
	return AdvisoryCapture{
		Subjects: []string{
			jetStreamAdvisoryConsumerRoot + "." + string(AdvisoryMsgTerminated) + "." + stream + ".*",
			jetStreamAdvisoryConsumerRoot + "." + string(AdvisoryConsumerDeleted) + "." + stream + ".*",
		},
		TransformSource:      jetStreamAdvisoryConsumerRoot + ".*." + stream + ".*",
		TransformDestination: strings.Join([]string{subjectRoot, s.instance, subjectAdvisory}, ".") + ".{{wildcard(1)}}.{{split(2," + consumerNameSeparator + ")}}",
	}, nil
}

func (s Subjects) Advisory(event AdvisoryEvent, consumer string) (string, error) {
	if !event.valid() {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonInvalidAdvisoryEvent)
	}
	tokens, err := consumerTokens(consumer)
	if err != nil {
		return "", err
	}
	return strings.Join(append([]string{subjectRoot, s.instance, subjectAdvisory, string(event)}, tokens...), "."), nil
}

func (s Subjects) AdvisoriesInTenant(tenantSlug string) (string, error) {
	if !plainToken(tenantSlug) || strings.Contains(tenantSlug, consumerNameSeparator) {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyTenantSlug)
	}
	return strings.Join([]string{subjectRoot, s.instance, subjectAdvisory, wildcard, wildcard, tenantSlug, allTokens}, "."), nil
}

// AdvisoriesAcrossTenants is the filter of the captured advisories of the consumers
// of every tenant: egregon.<instance>.advisory.*.*.*.> (event, consumer kind, tenant
// slug). It does not match the advisories of consumers without a tenant token in their
// name (egregon.<instance>.advisory.<EVENT>.<name>), which only AllAdvisories reads.
func (s Subjects) AdvisoriesAcrossTenants() string {
	return strings.Join([]string{subjectRoot, s.instance, subjectAdvisory, wildcard, wildcard, wildcard, allTokens}, ".")
}

func (s Subjects) AllAdvisories() string {
	return strings.Join([]string{subjectRoot, s.instance, subjectAdvisory, allTokens}, ".")
}

// ParseAdvisory reads one stored advisory: subject is the subject it was stored
// under (egregon.<I>.advisory.<EVENT>.<one or more consumer tokens>: a tenant
// consumer <kind>_<slug>_<id...> gives three or more, a platform consumer such as
// sandbox-<uid> gives one), body its JSON as JetStream wrote it. The subject must be a subject of
// the instance's advisory scope, the body must be the advisory the subject's
// event names, and the body's consumer must be the consumer the subject's tokens
// spell. No stream sequence is read: a termination is correlated by the request id and the
// addressee in its reason (see the termreason package), never by a number.
func (s Subjects) ParseAdvisory(subject string, body []byte) (Advisory, error) {
	rejected := func(reason string) (Advisory, error) {
		return Advisory{}, failure.New(failure.StageRead, failure.ClassRejected, reason)
	}
	prefix := strings.Join([]string{subjectRoot, s.instance, subjectAdvisory}, ".") + "."
	rest, ok := strings.CutPrefix(subject, prefix)
	if !ok {
		return rejected(ReasonNotAnAdvisorySubject)
	}
	tokens := strings.Split(rest, ".")
	if len(tokens) < 2 || !AdvisoryEvent(tokens[0]).valid() {
		return rejected(ReasonNotAnAdvisorySubject)
	}
	event, consumerParts := AdvisoryEvent(tokens[0]), tokens[1:]
	for _, token := range consumerParts {
		if token == "" {
			return rejected(ReasonNotAnAdvisorySubject)
		}
	}

	var in struct {
		Type       string  `json:"type"`
		Stream     string  `json:"stream"`
		Consumer   string  `json:"consumer"`
		Deliveries *uint64 `json:"deliveries"`
		Reason     string  `json:"reason"`
		Action     string  `json:"action"`
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	if err := decoder.Decode(&in); err != nil {
		return rejected(ReasonMalformedAdvisoryBody)
	}
	// The body is exactly one JSON document: anything but white space after it is not.
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return rejected(ReasonMalformedAdvisoryBody)
	}
	if in.Stream == "" || in.Consumer == "" || strings.Join(consumerParts, consumerNameSeparator) != in.Consumer {
		return rejected(ReasonAdvisoryBodyMismatch)
	}
	out := Advisory{Event: event, ConsumerTokens: consumerParts, Stream: in.Stream, Consumer: in.Consumer}
	switch event {
	case AdvisoryMsgTerminated:
		if in.Type != "io.nats.jetstream.advisory.v1.terminated" {
			return rejected(ReasonAdvisoryBodyMismatch)
		}
		if in.Deliveries == nil || *in.Deliveries == 0 {
			return rejected(ReasonMalformedAdvisoryBody)
		}
		out.Reason, out.Deliveries = in.Reason, *in.Deliveries
	case AdvisoryConsumerDeleted:
		if in.Type != "io.nats.jetstream.advisory.v1.consumer_action" || in.Action != "delete" {
			return rejected(ReasonAdvisoryBodyMismatch)
		}
	}
	return out, nil
}

func consumerTokens(name string) ([]string, error) {
	tokens := strings.Split(name, consumerNameSeparator)
	if len(tokens) < 3 {
		return nil, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonInvalidConsumerName)
	}
	for _, token := range tokens {
		if !plainToken(token) {
			return nil, failure.New(failure.StageAddress, failure.ClassInvalid, ReasonInvalidConsumerName)
		}
	}
	return tokens, nil
}

func plainToken(s string) bool {
	return s != "" && !strings.ContainsAny(s, ".*> \t\r\n")
}
