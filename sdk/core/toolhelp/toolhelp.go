// The top-level argument name "help" is reserved for the help standard; a declaration that uses it for a business argument is
// reported as a Collision and its entry is filtered, never reinterpreted.
package toolhelp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"unicode"
)

const (
	Property            = "help"
	Kind                = "tool_help"
	PropertyDescription = "Send {\"help\":true} alone for full usage, argument structures and examples without running this tool."
)

// QueueTaskMetaKey is the top-level result _meta key that names a queue task a result belongs to. A help result never
// carries it: help has no effect, and a reader that closes a queue task from a result must find nothing to close. The
// nested original declaration keeps its own metadata.
const QueueTaskMetaKey = "egregon.ai/queue-task"

var publishedMetaKeys = []string{"egregon.ai/references", "egregon.ai/delivery", "egregon.ai/closes-queue-task", QueueTaskMetaKey}

var (
	ErrInvalidRequest = errors.New("invalid help request")
	ErrReserved       = errors.New("the argument name \"help\" is reserved")
)

type member struct {
	key   string
	value json.RawMessage
}

func members(raw []byte) (found []member, ok bool) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, false
	}
	for decoder.More() {
		token, err := decoder.Token()
		key, isString := token.(string)
		if err != nil || !isString {
			return nil, false
		}
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return nil, false
		}
		found = append(found, member{key, value})
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') {
		return nil, false
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, false
	}
	return found, true
}

func encode(v any) []byte {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		panic(fmt.Sprintf("toolhelp: a value that cannot fail to encode failed: %v", err))
	}
	return bytes.TrimRight(buffer.Bytes(), "\n")
}

// Parse recognises a help request in the raw arguments of a call.
//
// The arguments are a help request exactly when they are the object {"help":true} alone. When the object has a help member
// in any other form (false, null, a non-boolean, other members beside it, or a repeated key anywhere at the top level) the
// call is refused with ErrInvalidRequest. Arguments without a help member - including absent, malformed or non-object
// arguments - are not a help request and are left, unchanged, to the ordinary validation of the owner.
func Parse(arguments json.RawMessage) (bool, error) {
	fields, ok := members(arguments)
	if !ok {
		return false, nil
	}
	declared := false
	for _, f := range fields {
		declared = declared || f.key == Property
	}
	if !declared {
		return false, nil
	}
	seen := map[string]bool{}
	for _, f := range fields {
		if seen[f.key] {
			return false, fmt.Errorf("%w: the argument %q is repeated; send {\"help\":true} alone", ErrInvalidRequest, f.key)
		}
		seen[f.key] = true
	}
	if len(fields) != 1 {
		return false, fmt.Errorf("%w: help cannot be combined with other arguments; send {\"help\":true} alone", ErrInvalidRequest)
	}
	if string(bytes.TrimSpace(fields[0].value)) != "true" {
		return false, fmt.Errorf("%w: help must be the boolean true, got %s; send {\"help\":true} alone", ErrInvalidRequest, bytes.TrimSpace(fields[0].value))
	}
	return true, nil
}

type declaration struct {
	Name        string          `json:"name"`
	Title       string          `json:"title"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
}

func parseDeclaration(full json.RawMessage) (declaration, error) {
	var d declaration
	if err := json.Unmarshal(full, &d); err != nil {
		return d, fmt.Errorf("the tool declaration is not a JSON object: %w", err)
	}
	if d.Name == "" {
		return d, errors.New("the tool declaration has no name")
	}
	return d, nil
}

// Collision reports, as an error wrapping ErrReserved, an ORIGINAL declaration whose input schema declares the reserved
// top-level property "help" in any form: a property merely equal to the generated help property is still a collision,
// because identical prose is no proof of where a declaration comes from.
func Collision(full json.RawMessage) error {
	d, err := parseDeclaration(full)
	if err != nil {
		return err
	}
	_, err = signatureOf(d.InputSchema, false)
	if errors.Is(err, ErrReserved) {
		return fmt.Errorf("tool %q: %w", d.Name, err)
	}
	return nil
}

var helpProperty = map[string]any{"type": "boolean", "description": PropertyDescription}

// Signature is the compact discovery signature of an input schema: a root object whose properties are every original
// top-level property name with its exact `type` member (or {} when it has none), plus the help property. It carries no
// required list, nested constraint, $defs, $ref, default, example or prose, and is deliberately not a validation schema:
// the owner validates the exact original arguments.
//
// Signature is for consumers that re-derive from an already PUBLISHED signature (executor CLI flags, ExternalClient
// listings): for those the result is the same signature, so its help property of exactly the generated form is accepted.
// An original declaration is never read with it; Publish and Collision treat every original top-level help property as the
// reserved collision it is.
func Signature(inputSchema json.RawMessage) (json.RawMessage, error) {
	return signatureOf(inputSchema, true)
}

func signatureOf(inputSchema json.RawMessage, published bool) (json.RawMessage, error) {
	var buffer bytes.Buffer
	buffer.WriteString(`{"type":"object","properties":{`)
	if len(bytes.TrimSpace(inputSchema)) > 0 {
		root, ok := members(inputSchema)
		if !ok {
			return nil, errors.New("the input schema is not a JSON object")
		}
		var properties []member
		seen := false
		for _, f := range root {
			if f.key != "properties" {
				continue
			}
			if seen {
				return nil, errors.New("the input schema has more than one \"properties\"")
			}
			seen = true
			if properties, ok = members(f.value); !ok {
				return nil, errors.New("the \"properties\" of the input schema is not a JSON object")
			}
		}
		names := map[string]bool{}
		for _, property := range properties {
			if names[property.key] {
				return nil, fmt.Errorf("the input schema declares the property %q twice", property.key)
			}
			names[property.key] = true
			if property.key == Property {
				var declared map[string]any
				if !published || json.Unmarshal(property.value, &declared) != nil || !reflect.DeepEqual(declared, helpProperty) {
					return nil, ErrReserved
				}
				continue
			}
			buffer.Write(encode(property.key))
			buffer.WriteByte(':')
			buffer.Write(typeOf(property.value))
			buffer.WriteByte(',')
		}
	}
	buffer.Write(encode(Property))
	buffer.WriteString(`:{"type":"boolean","description":`)
	buffer.Write(encode(PropertyDescription))
	buffer.WriteString("}}}")
	return buffer.Bytes(), nil
}

func typeOf(property json.RawMessage) []byte {
	fields, ok := members(property)
	if ok {
		for _, f := range fields {
			var compact bytes.Buffer
			if f.key == "type" && json.Compact(&compact, f.value) == nil {
				return append(append([]byte(`{"type":`), compact.Bytes()...), '}')
			}
		}
	}
	return []byte("{}")
}

type annotations struct {
	ReadOnlyHint    *bool `json:"readOnlyHint,omitempty"`
	DestructiveHint *bool `json:"destructiveHint,omitempty"`
	IdempotentHint  *bool `json:"idempotentHint,omitempty"`
	OpenWorldHint   *bool `json:"openWorldHint,omitempty"`
}

type entry struct {
	Name         string                     `json:"name"`
	Description  string                     `json:"description,omitempty"`
	InputSchema  json.RawMessage            `json:"inputSchema"`
	Annotations  *annotations               `json:"annotations,omitempty"`
	Execution    json.RawMessage            `json:"execution,omitempty"`
	Meta         map[string]json.RawMessage `json:"_meta,omitempty"`
	Filtered     bool                       `json:"filtered"`
	FilterReason string                     `json:"filter_reason,omitempty"`
}

// Only a declaration that cannot be read at all is an error: Publish is for the native declarations of the owner, whose defect must fail loudly.
// A declaration that uses the reserved help argument is published as a filtered entry with the reason.
func Publish(full json.RawMessage, summary string) (json.RawMessage, error) {
	return publish(full, summary)
}

// PublishExternal is Publish for a declaration the platform does not author (a third-party or SDK source). A declaration
// that is named but otherwise unreadable (an inputSchema that is not an object, a repeated "properties", a repeated
// property name, a mistyped title, malformed annotations or metadata) is published as a filtered entry with the reason, exactly like a
// reserved-help collision, so one defective tool never fails the discovery of the whole source. The declaration is not
// otherwise reinterpreted. Only a declaration that is not an object or has no name, which cannot even name its entry, is an
// error: the caller skips that tool and says why.
func PublishExternal(full json.RawMessage, summary string) (json.RawMessage, error) {
	var named struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(full, &named); err != nil {
		return nil, fmt.Errorf("the tool declaration is not a JSON object with a string name: %w", err)
	}
	if named.Name == "" {
		return nil, errors.New("the tool declaration has no name")
	}
	published, err := publish(full, summary)
	if err != nil {
		return filtered(named.Name, summary, fmt.Sprintf("the tool declaration cannot be published: %v", err)), nil
	}
	return published, nil
}

func filtered(name, summary, reason string) json.RawMessage {
	return encode(entry{Name: name, Description: summary, InputSchema: json.RawMessage(`{"type":"object"}`), Filtered: true, FilterReason: reason})
}

func publish(full json.RawMessage, summary string) (json.RawMessage, error) {
	d, err := parseDeclaration(full)
	if err != nil {
		return nil, err
	}
	var original struct {
		Annotations map[string]json.RawMessage `json:"annotations"`
		Execution   json.RawMessage            `json:"execution"`
		Meta        map[string]json.RawMessage `json:"_meta"`
	}
	if err := json.Unmarshal(full, &original); err != nil {
		return nil, fmt.Errorf("tool %q: %w", d.Name, err)
	}
	signature, err := signatureOf(d.InputSchema, false)
	if errors.Is(err, ErrReserved) {
		return filtered(d.Name, summary, fmt.Sprintf("the tool declares the top-level argument %q, which is reserved for tool help; its owner must rename that argument", Property)), nil
	}
	if err != nil {
		return nil, fmt.Errorf("tool %q: %w", d.Name, err)
	}
	published := entry{Name: d.Name, Description: summary, InputSchema: signature, Execution: original.Execution}
	published.Annotations = &annotations{
		ReadOnlyHint: boolOf(original.Annotations["readOnlyHint"]), DestructiveHint: boolOf(original.Annotations["destructiveHint"]),
		IdempotentHint: boolOf(original.Annotations["idempotentHint"]), OpenWorldHint: boolOf(original.Annotations["openWorldHint"]),
	}
	if *published.Annotations == (annotations{}) {
		published.Annotations = nil
	}
	for _, key := range publishedMetaKeys {
		if value, ok := original.Meta[key]; ok {
			if published.Meta == nil {
				published.Meta = map[string]json.RawMessage{}
			}
			published.Meta[key] = value
		}
	}
	return encode(published), nil
}

func boolOf(raw json.RawMessage) *bool {
	var value bool
	if json.Unmarshal(raw, &value) != nil {
		return nil
	}
	return &value
}

// ExternalSummary is the short purpose of a tool whose owner authors none: the nonblank title, else the nonblank
// annotations.title, else the first complete sentence of the first nonempty description paragraph, else that whole
// paragraph. Only surrounding whitespace is trimmed; nothing is shortened or judged.
func ExternalSummary(full json.RawMessage) string {
	var original struct {
		Title       string `json:"title"`
		Description string `json:"description"`
		Annotations struct {
			Title string `json:"title"`
		} `json:"annotations"`
	}
	if json.Unmarshal(full, &original) != nil {
		return ""
	}
	for _, title := range []string{original.Title, original.Annotations.Title} {
		if strings.TrimSpace(title) != "" {
			return strings.TrimSpace(title)
		}
	}
	for _, paragraph := range strings.Split(strings.ReplaceAll(original.Description, "\r\n", "\n"), "\n\n") {
		paragraph = strings.TrimSpace(paragraph)
		if paragraph == "" {
			continue
		}
		runes := []rune(paragraph)
		for i, r := range runes {
			if (r == '.' || r == '!' || r == '?') && (i+1 == len(runes) || unicode.IsSpace(runes[i+1])) {
				return string(runes[:i+1])
			}
		}
		return paragraph
	}
	return ""
}

func Text(full json.RawMessage) (string, error) {
	d, err := parseDeclaration(full)
	if err != nil {
		return "", err
	}
	var original struct {
		OutputSchema json.RawMessage `json:"outputSchema"`
		Annotations  json.RawMessage `json:"annotations"`
		Meta         json.RawMessage `json:"_meta"`
		Examples     json.RawMessage `json:"examples"`
	}
	if err := json.Unmarshal(full, &original); err != nil {
		return "", err
	}
	var out strings.Builder
	out.WriteString(d.Name + "\n")
	if d.Title != "" {
		out.WriteString("\nTitle: " + d.Title + "\n")
	}
	if d.Description != "" {
		out.WriteString("\n" + d.Description + "\n")
	}
	for _, section := range []struct {
		title string
		value json.RawMessage
	}{{"Input schema", d.InputSchema}, {"Output schema", original.OutputSchema}, {"Examples", original.Examples}, {"Annotations", original.Annotations}, {"_meta", original.Meta}} {
		if len(bytes.TrimSpace(section.value)) == 0 {
			continue
		}
		var pretty bytes.Buffer
		if json.Indent(&pretty, section.value, "", "  ") != nil {
			pretty.Write(section.value)
		}
		out.WriteString("\n" + section.title + ":\n" + pretty.String() + "\n")
	}
	return out.String(), nil
}

// Result never carries a top-level _meta, so no reader can take it for the receipt of a queue task.
func Result(full json.RawMessage) (json.RawMessage, error) {
	text, err := Text(full)
	if err != nil {
		return nil, err
	}
	type block struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	type structured struct {
		Kind string          `json:"kind"`
		Tool json.RawMessage `json:"tool"`
	}
	return encode(struct {
		Content           []block    `json:"content"`
		StructuredContent structured `json:"structuredContent"`
	}{[]block{{"text", text}}, structured{Kind, full}}), nil
}

// ParseResult reads a help result and returns the full original declaration it carries. A result that is not a help
// result, a tool error, or one that names a queue task is an error: a help answer is never partial and never falls back to
// anything else.
func ParseResult(result []byte) (json.RawMessage, error) {
	var parsed struct {
		IsError           bool                       `json:"isError"`
		Meta              map[string]json.RawMessage `json:"_meta"`
		StructuredContent *struct {
			Kind string          `json:"kind"`
			Tool json.RawMessage `json:"tool"`
		} `json:"structuredContent"`
	}
	if err := json.Unmarshal(result, &parsed); err != nil {
		return nil, fmt.Errorf("the help answer is not an MCP result: %w", err)
	}
	switch {
	case parsed.IsError:
		return nil, errors.New("the help answer is a tool error, not a help result")
	case parsed.StructuredContent == nil || parsed.StructuredContent.Kind != Kind:
		return nil, fmt.Errorf("the answer is not a help result: structuredContent.kind is not %q", Kind)
	case !bytes.HasPrefix(bytes.TrimSpace(parsed.StructuredContent.Tool), []byte("{")):
		return nil, errors.New("the help result has no tool declaration object in structuredContent.tool")
	}
	if _, named := parsed.Meta[QueueTaskMetaKey]; named {
		return nil, fmt.Errorf("the help result names a queue task in _meta[%q]; a help result never does", QueueTaskMetaKey)
	}
	return parsed.StructuredContent.Tool, nil
}
