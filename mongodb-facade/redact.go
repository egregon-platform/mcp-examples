package main

import (
	"encoding/json"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"unicode"
)

const (
	redacted          = "[redacted]"
	maxErrorTextRunes = 512
)

var connectionURIPattern = regexp.MustCompile(`mongodb(?:\+srv)?://\S+`)

// redactor removes what the hidden connect must never show a caller from the text of an error of the MongoDB MCP server or of the driver: any connection string, and the login of the call in every form an error may echo it in. The
// MongoDB server's own redaction knows only the secrets it was started with, not the login of this call.
type redactor struct{ secrets []string }

func newRedactor(secrets ...string) redactor {
	seen := map[string]bool{}
	var variants []string
	add := func(v string) {
		if v != "" && !seen[v] {
			seen[v] = true
			variants = append(variants, v)
		}
	}
	for _, secret := range secrets {
		add(secret)
		add(percentEncode(secret))
		add(url.QueryEscape(secret))
		add(url.PathEscape(secret))
		quoted, _ := json.Marshal(secret)
		add(string(quoted[1 : len(quoted)-1]))
	}
	sort.Slice(variants, func(i, j int) bool { return len(variants[i]) > len(variants[j]) })
	return redactor{secrets: variants}
}

func (r redactor) text(s string) string {
	s = connectionURIPattern.ReplaceAllString(s, "mongodb://"+redacted)
	for _, secret := range r.secrets {
		s = strings.ReplaceAll(s, secret, redacted)
	}
	s = strings.Map(func(c rune) rune {
		if unicode.IsControl(c) {
			return ' '
		}
		return c
	}, strings.ToValidUTF8(s, "?"))
	if runes := []rune(s); len(runes) > maxErrorTextRunes {
		s = string(runes[:maxErrorTextRunes]) + "…"
	}
	return s
}
