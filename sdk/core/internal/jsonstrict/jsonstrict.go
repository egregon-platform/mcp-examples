// Package jsonstrict owns what counts as an unambiguous JSON object for the
// security-relevant documents core reads (JOSE headers, JWT claims, JWKS). The
// standard decoder keeps the last of two equal member names; a verifier that
// reads one value while another reader reads the other is a confusion attack,
// so duplicates are refused here, once, for every caller.
package jsonstrict

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

var (
	// ErrMalformed: not valid, single-value, UTF-8 JSON (or nested too deeply).
	ErrMalformed       = errors.New("egregon core: malformed JSON")
	ErrDuplicateMember = errors.New("egregon core: duplicate JSON member name")
	ErrNotObject       = errors.New("egregon core: JSON value is not an object")
)

// maxDepth bounds nesting. JOSE headers, JWT claims and JWKS nest at most three
// levels; the bound only keeps hostile input from costing memory.
const maxDepth = 32

// Object decodes data, which must be exactly one JSON object in valid UTF-8, and
// returns its members as raw JSON. Duplicate member names at any depth are
// ErrDuplicateMember, never last-wins. Member names are compared after JSON
// unescaping, so "a" and "\u0061" are the same name.
func Object(data []byte) (map[string]json.RawMessage, error) {
	if !utf8.Valid(data) {
		return nil, ErrMalformed
	}
	if err := checkUnique(data); err != nil {
		return nil, err
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(data, &members); err != nil || members == nil {
		return nil, ErrNotObject
	}
	return members, nil
}

type frame struct {
	object    bool
	expectKey bool
	names     map[string]struct{}
}

func checkUnique(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var stack []frame
	completed := false
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			if !completed {
				return ErrMalformed
			}
			return nil
		}
		if err != nil || completed {
			return ErrMalformed
		}
		if delim, ok := tok.(json.Delim); ok {
			switch delim {
			case '{', '[':
				if len(stack) == maxDepth {
					return ErrMalformed
				}
				f := frame{object: delim == '{'}
				if f.object {
					f.expectKey = true
					f.names = map[string]struct{}{}
				}
				stack = append(stack, f)
			default:
				stack = stack[:len(stack)-1]
				if n := len(stack); n > 0 && stack[n-1].object {
					stack[n-1].expectKey = true
				}
			}
		} else if n := len(stack); n > 0 && stack[n-1].object {
			top := &stack[n-1]
			if top.expectKey {
				name, _ := tok.(string)
				if _, dup := top.names[name]; dup {
					return ErrDuplicateMember
				}
				top.names[name] = struct{}{}
				top.expectKey = false
			} else {
				top.expectKey = true
			}
		}
		if len(stack) == 0 {
			completed = true
		}
	}
}
