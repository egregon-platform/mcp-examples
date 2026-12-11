// Package termreason owns the text Core hands to JetStream when a delivery is terminated, and reads it back from
// the MSG_TERMINATED advisory the broker stores. It is the one place that knows the format: the Envelope id of the
// terminated message (when it decoded) and the stage, class and reason of the cause, so that whoever sent the message
// can tell which request was terminated and why without keeping the stream sequence of anything.
//
// The text is bounded and versioned:
//
//	egregon-term/1 id=<url-escaped Envelope id> to=<kind>:<url-escaped namespace>:<url-escaped name> stage=<stage> class=<class> reason=<reason>
//
// to is the addressee of the terminated message: the Address oneof case name, the namespace (empty for a
// cluster-scoped kind) and the name; the UID is not part of it, a consumer is per resource. A sender accepts the
// termination as the fate of its request only when both id and to match what it sent (core.NativeDeliveryFailure.Concerns).
//
// id and to are omitted when the packet did not decode (or when longer than MaxIDLen / MaxRecipientLen once escaped). stage, class and
// reason are Core's own snake_case tokens; nothing from a payload, a credential or a failure Detail is ever written.
package termreason

import (
	"errors"
	"net/url"
	"strings"
)

const (
	version         = "egregon-term/1"
	MaxIDLen        = 160
	MaxRecipientLen = 400
	maxTokenLen     = 64
)

var ErrNotATermReason = errors.New("termreason: not a reason written by core")

type Cause struct {
	Stage, Class, Reason string
}

type Recipient struct {
	Kind, Namespace, Name string
}

type Reason struct {
	RequestID string
	Recipient Recipient
	Cause     Cause
}

func Format(r Reason) string {
	requestID, cause := r.RequestID, r.Cause
	var b strings.Builder
	b.WriteString(version)
	if escaped := url.QueryEscape(requestID); requestID != "" && len(escaped) <= MaxIDLen {
		b.WriteString(" id=")
		b.WriteString(escaped)
	}
	if r.Recipient != (Recipient{}) {
		to := r.Recipient.Kind + ":" + url.QueryEscape(r.Recipient.Namespace) + ":" + url.QueryEscape(r.Recipient.Name)
		if len(to) <= MaxRecipientLen {
			b.WriteString(" to=" + to)
		}
	}
	b.WriteString(" stage=" + token(cause.Stage) + " class=" + token(cause.Class) + " reason=" + token(cause.Reason))
	return b.String()
}

func Parse(text string) (Reason, error) {
	fields := strings.Split(text, " ")
	if len(fields) < 4 || fields[0] != version {
		return Reason{}, ErrNotATermReason
	}
	seen := map[string]string{}
	for _, field := range fields[1:] {
		key, value, ok := strings.Cut(field, "=")
		if !ok || key == "" {
			return Reason{}, ErrNotATermReason
		}
		if _, twice := seen[key]; twice {
			return Reason{}, ErrNotATermReason
		}
		seen[key] = value
	}
	out := Reason{Cause: Cause{Stage: seen["stage"], Class: seen["class"], Reason: seen["reason"]}}
	if out.Cause.Stage == "" || out.Cause.Class == "" || out.Cause.Reason == "" {
		return Reason{}, ErrNotATermReason
	}
	if escaped, ok := seen["id"]; ok {
		var err error
		if len(escaped) > MaxIDLen {
			return Reason{}, ErrNotATermReason
		}
		if out.RequestID, err = url.QueryUnescape(escaped); err != nil {
			return Reason{}, ErrNotATermReason
		}
	}
	if to, ok := seen["to"]; ok {
		parts := strings.Split(to, ":")
		if len(parts) != 3 || len(to) > MaxRecipientLen || parts[0] == "" {
			return Reason{}, ErrNotATermReason
		}
		namespace, errNamespace := url.QueryUnescape(parts[1])
		name, errName := url.QueryUnescape(parts[2])
		if errNamespace != nil || errName != nil || name == "" {
			return Reason{}, ErrNotATermReason
		}
		out.Recipient = Recipient{Kind: parts[0], Namespace: namespace, Name: name}
	}
	return out, nil
}

func token(s string) string {
	if len(s) > maxTokenLen {
		s = s[:maxTokenLen]
	}
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' {
			return r
		}
		return '_'
	}, s)
}
