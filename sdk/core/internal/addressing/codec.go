package addressing

import (
	"strings"
	"unicode/utf8"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
)

const (
	ReasonEmptyToken  = "empty_token"
	ReasonInvalidUTF8 = "invalid_utf8"
)

const upperHex = "0123456789ABCDEF"

// EncodeToken makes value exactly one NATS subject token. The bytes of the
// UTF-8 value in [A-Za-z0-9_-] are kept; every other byte becomes uppercase
// %HH (so "%", ".", "*", ">" become %25, %2E, %2A, %3E). Empty and non-UTF-8
// values are rejected; no Unicode normalization is applied. Distinct values give
// distinct tokens, and a "." or a wildcard character of the value never appears
// in the token, so a value can neither split into several tokens nor widen a filter.
func EncodeToken(value string) (string, error) {
	if value == "" {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonEmptyToken)
	}
	if !utf8.ValidString(value) {
		return "", failure.New(failure.StageAddress, failure.ClassInvalid, ReasonInvalidUTF8)
	}
	var b strings.Builder
	b.Grow(len(value))
	for i := 0; i < len(value); i++ {
		c := value[i]
		if isTokenByte(c) {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(upperHex[c>>4])
		b.WriteByte(upperHex[c&0x0F])
	}
	return b.String(), nil
}

func isTokenByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-'
}
