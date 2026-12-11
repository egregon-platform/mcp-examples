package jws

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsonstrict"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jwks"
)

const (
	ReasonMalformedToken   = "malformed_token"
	ReasonDuplicateMember  = "duplicate_member"
	ReasonUnsupportedAlg   = "unsupported_alg"
	ReasonWrongType        = "wrong_type"
	ReasonMissingKeyID     = "missing_key_id"
	ReasonKeyLocatorHeader = "key_locator_header"
	// ReasonUnsupportedCrit: the protected header has a crit or b64 member. Core
	// understands no critical extension, and go-jose understands exactly one, b64,
	// which changes the signing input (go-jose shared.go supportedCritical).
	ReasonUnsupportedCrit = "unsupported_crit"
	ReasonBadSignature    = "bad_signature"
	ReasonMissingClaim    = "missing_claim"
	ReasonWrongClaimType  = "wrong_claim_type"
	ReasonBadNumericDate  = "bad_numeric_date"
)

type Rules struct {
	// Algorithms is the allow-list for the protected header alg. "none" and
	// HMAC algorithms are never accepted regardless of the list.
	Algorithms []string
	Type       string
	// RejectKeyLocators makes jku, x5u, x5c or jwk in the protected header a
	// rejection. Even when false they are never used to find a key.
	RejectKeyLocators bool
}

type Header struct {
	Algorithm string
	Type      string
	KeyID     string
}

type Verified struct {
	Header Header
	Claims Claims
}

// Verify never reads time claims; the profile decides what they mean. Only the one alg named by the header, after it passed the allow-list,
// is offered to go-jose's ParseSignedCompact (go-jose jws.go: parseSignedCompact), which refuses any other alg itself. Compact segments must be
// canonical unpadded base64url, so one token has one encoding.
func Verify(ctx context.Context, compact string, keys *jwks.Source, rules Rules) (Verified, error) {
	parts := strings.Split(compact, ".")
	if len(parts) != 3 {
		return Verified{}, reject(ReasonMalformedToken)
	}
	for _, part := range parts {
		if !isBase64URL(part) {
			return Verified{}, reject(ReasonMalformedToken)
		}
	}
	rawHeader, err := base64.RawURLEncoding.Strict().DecodeString(parts[0])
	if err != nil {
		return Verified{}, reject(ReasonMalformedToken)
	}
	header, err := jsonstrict.Object(rawHeader)
	if err != nil {
		return Verified{}, rejectJSON(err)
	}

	alg, err := headerString(header, "alg", ReasonUnsupportedAlg)
	if err != nil {
		return Verified{}, err
	}
	if neverAccepted(alg) || !contains(rules.Algorithms, alg) {
		return Verified{}, reject(ReasonUnsupportedAlg)
	}
	var typ string
	if raw, ok := header["typ"]; ok {
		if typ, ok = asString(raw); !ok {
			return Verified{}, reject(ReasonMalformedToken)
		}
	}
	if rules.Type != "" && typ != rules.Type {
		return Verified{}, reject(ReasonWrongType)
	}
	if rules.RejectKeyLocators {
		for _, name := range keyLocatorHeaders {
			if _, present := header[name]; present {
				return Verified{}, reject(ReasonKeyLocatorHeader)
			}
		}
	}
	for _, name := range criticalHeaders {
		if _, present := header[name]; present {
			return Verified{}, reject(ReasonUnsupportedCrit)
		}
	}
	kid, err := headerString(header, "kid", ReasonMissingKeyID)
	if err != nil {
		return Verified{}, err
	}
	if kid == "" {
		return Verified{}, reject(ReasonMissingKeyID)
	}

	key, err := keys.Key(ctx, kid, alg)
	if err != nil {
		return Verified{}, err
	}

	object, err := jose.ParseSignedCompact(compact, []jose.SignatureAlgorithm{jose.SignatureAlgorithm(alg)})
	if err != nil || len(object.Signatures) != 1 {
		return Verified{}, reject(ReasonMalformedToken)
	}
	payload, err := object.Verify(key.Public)
	if err != nil {
		return Verified{}, reject(ReasonBadSignature)
	}
	members, err := jsonstrict.Object(payload)
	if err != nil {
		if errors.Is(err, jsonstrict.ErrDuplicateMember) {
			return Verified{}, reject(ReasonDuplicateMember)
		}
		return Verified{}, reject(ReasonMalformedToken)
	}
	return Verified{
		Header: Header{Algorithm: alg, Type: typ, KeyID: kid},
		Claims: Claims{members: members},
	}, nil
}

// UnverifiedType reads the protected header typ of a compact JWS WITHOUT checking its signature or any key. What it
// returns is attacker-controlled text: it may only select which verifier reads the token, and that verifier checks typ
// itself. A missing typ is the empty string; a header that is not canonical JSON or a typ that is not a string is
// malformed.
func UnverifiedType(compact string) (string, error) {
	parts := strings.Split(compact, ".")
	if len(parts) != 3 {
		return "", reject(ReasonMalformedToken)
	}
	rawHeader, err := base64.RawURLEncoding.Strict().DecodeString(parts[0])
	if err != nil {
		return "", reject(ReasonMalformedToken)
	}
	header, err := jsonstrict.Object(rawHeader)
	if err != nil {
		return "", rejectJSON(err)
	}
	raw, ok := header["typ"]
	if !ok {
		return "", nil
	}
	typ, ok := asString(raw)
	if !ok {
		return "", reject(ReasonMalformedToken)
	}
	return typ, nil
}

// UnverifiedExpiry reads the exp claim of a compact JWS WITHOUT checking its signature or any key. It is only for a token
// that the caller itself holds to send, never to admit one: Core bounds with it how long it publishes its own reply.
func UnverifiedExpiry(compact string) (time.Time, error) {
	parts := strings.Split(compact, ".")
	if len(parts) != 3 {
		return time.Time{}, reject(ReasonMalformedToken)
	}
	payload, err := base64.RawURLEncoding.Strict().DecodeString(parts[1])
	if err != nil {
		return time.Time{}, reject(ReasonMalformedToken)
	}
	members, err := jsonstrict.Object(payload)
	if err != nil {
		return time.Time{}, rejectJSON(err)
	}
	return Claims{members: members}.Time("exp")
}

var keyLocatorHeaders = [...]string{"jku", "x5u", "x5c", "jwk"}

var criticalHeaders = [...]string{"crit", "b64"}

func reject(reason string) *failure.Error {
	return failure.New(failure.StageToken, failure.ClassRejected, reason)
}

func rejectJSON(err error) *failure.Error {
	if errors.Is(err, jsonstrict.ErrDuplicateMember) {
		return reject(ReasonDuplicateMember)
	}
	return reject(ReasonMalformedToken)
}

func neverAccepted(alg string) bool {
	return alg == "none" || strings.HasPrefix(alg, "HS")
}

func contains(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}

func isBase64URL(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

func headerString(header map[string]json.RawMessage, name, missingReason string) (string, error) {
	raw, ok := header[name]
	if !ok {
		return "", reject(missingReason)
	}
	s, ok := asString(raw)
	if !ok {
		return "", reject(ReasonMalformedToken)
	}
	return s, nil
}

func asString(raw json.RawMessage) (string, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

type Claims struct {
	members map[string]json.RawMessage
}

func (c Claims) Names() []string {
	names := make([]string, 0, len(c.members))
	for name := range c.members {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (c Claims) raw(name string) (json.RawMessage, error) {
	raw, ok := c.members[name]
	if !ok {
		return nil, reject(ReasonMissingClaim)
	}
	return bytes.TrimSpace(raw), nil
}

func (c Claims) String(name string) (string, error) {
	raw, err := c.raw(name)
	if err != nil {
		return "", err
	}
	s, ok := asString(raw)
	if !ok {
		return "", reject(ReasonWrongClaimType)
	}
	return s, nil
}

func (c Claims) Strings(name string) ([]string, error) {
	raw, err := c.raw(name)
	if err != nil {
		return nil, err
	}
	if s, ok := asString(raw); ok {
		return []string{s}, nil
	}
	if len(raw) == 0 || raw[0] != '[' {
		return nil, reject(ReasonWrongClaimType)
	}
	var elements []json.RawMessage
	if err := json.Unmarshal(raw, &elements); err != nil {
		return nil, reject(ReasonWrongClaimType)
	}
	out := make([]string, 0, len(elements))
	for _, element := range elements {
		s, ok := asString(element)
		if !ok {
			return nil, reject(ReasonWrongClaimType)
		}
		out = append(out, s)
	}
	return out, nil
}

func (c Claims) Object(name string) (Claims, error) {
	raw, err := c.raw(name)
	if err != nil {
		return Claims{}, err
	}
	if len(raw) == 0 || raw[0] != '{' {
		return Claims{}, reject(ReasonWrongClaimType)
	}
	members, err := jsonstrict.Object(raw)
	if err != nil {
		return Claims{}, reject(ReasonWrongClaimType)
	}
	return Claims{members: members}, nil
}

const (
	minUnixSeconds = -62135596800
	maxUnixSeconds = 253402300799
)

// Time reads a NumericDate exactly. The member must be a plain decimal JSON
// number: integer or fraction of at most 9 digits, trailing zeros allowed, a
// leading minus allowed. Strings, exponents, more than 9 fractional digits and
// values not representable as time.Time (outside the years 0001 to 9999) are
// ReasonBadNumericDate. The value never passes through float64 or a JOSE library
// NumericDate. Negative values with a fraction keep their exact instant (-1.5 is
// 1.5 s before the epoch).
func (c Claims) Time(name string) (time.Time, error) {
	raw, err := c.raw(name)
	if err != nil {
		return time.Time{}, err
	}
	t, ok := parseNumericDate(string(raw))
	if !ok {
		return time.Time{}, reject(ReasonBadNumericDate)
	}
	return t, nil
}

func parseNumericDate(s string) (time.Time, bool) {
	negative := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	whole, fraction, hasFraction := strings.Cut(s, ".")
	if !allDigits(whole) || (len(whole) > 1 && whole[0] == '0') {
		return time.Time{}, false
	}
	var nanos int64
	if hasFraction {
		if !allDigits(fraction) || len(fraction) > 9 {
			return time.Time{}, false
		}
		var err error
		if nanos, err = strconv.ParseInt(fraction+strings.Repeat("0", 9-len(fraction)), 10, 64); err != nil {
			return time.Time{}, false
		}
	}
	seconds, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || seconds > maxUnixSeconds+1 {
		return time.Time{}, false
	}
	if negative {
		seconds, nanos = -seconds, -nanos
	}
	t := time.Unix(seconds, nanos)
	if t.Before(time.Unix(minUnixSeconds, 0)) || !t.Before(time.Unix(maxUnixSeconds+1, 0)) {
		return time.Time{}, false
	}
	return t, true
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
