package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "egregon.ai/core/telemetry"

// Source is the record-level context a source states about a record: the verified logical cluster, the scope and the
// resource the record is about. It is a claim only the per-instance SDK receiver accepts; the policy Collector
// derives the Tenant and the namespace lifetime from it with its own generated mapping.
type Source struct {
	Cluster      string
	Scope        string
	Namespace    string
	NamespaceUID string // empty unless truly known
	Kind         string
	Name         string
	UID          string
}

func (s Source) Attributes() []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, 7)
	for _, kv := range [...]struct{ key, value string }{
		{AttrCluster, s.Cluster}, {AttrScopeRequested, s.Scope}, {AttrNamespaceName, s.Namespace}, {AttrNamespaceUID, s.NamespaceUID},
		{AttrKind, s.Kind}, {AttrName, s.Name}, {AttrUID, s.UID},
	} {
		if kv.value != "" {
			out = append(out, attribute.String(kv.key, kv.value))
		}
	}
	return out
}

type SecretRef struct {
	Namespace       string
	Name            string
	UID             string
	ResourceVersion string
	Selection       string
}

func (r SecretRef) Attributes() []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, 5)
	for _, kv := range [...]struct{ key, value string }{
		{AttrSecretNamespace, r.Namespace}, {AttrSecretName, r.Name}, {AttrSecretUID, r.UID},
		{AttrSecretResourceVersion, r.ResourceVersion}, {AttrSecretSelection, r.Selection},
	} {
		if kv.value != "" {
			out = append(out, attribute.String(kv.key, kv.value))
		}
	}
	return out
}

type Content struct {
	Field        string
	value        attribute.Value
	originalSize int
	truncated    bool
}

func TextContent(field, text string) Content {
	value := text
	if len(value) > MaxContentBytes {
		cut := MaxContentBytes
		for cut > 0 && !utf8.RuneStart(value[cut]) {
			cut--
		}
		value = value[:cut]
	}
	return Content{Field: field, value: attribute.StringValue(value), originalSize: len(text), truncated: len(value) < len(text)}
}

// JSONContent is a structured content field decoded from raw JSON, so that the Collector redaction processor sees
// nested keys and values. MaxContentBytes bounds the compact JSON encoding of the kept structure: strings are cut,
// trailing array elements and object members (keys sorted) are omitted, a key is never cut. JSON null is an empty
// value, integers within int64 are int64, other numbers are float64 when that float is exactly the written decimal
// and otherwise their literal text. Bytes that are not one JSON value are carried as text.
func JSONContent(field string, raw []byte) Content {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var decoded any
	if decoder.Decode(&decoded) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return TextContent(field, string(raw))
	}
	budget := MaxContentBytes
	value, truncated, kept := fitValue(decoded, &budget)
	return Content{Field: field, value: value, originalSize: len(raw), truncated: truncated || !kept}
}

func fitValue(v any, budget *int) (value attribute.Value, truncated, kept bool) {
	switch v := v.(type) {
	case nil:
		return spend(budget, len("null"), attribute.Value{})
	case bool:
		if v {
			return spend(budget, len("true"), attribute.BoolValue(v))
		}
		return spend(budget, len("false"), attribute.BoolValue(v))
	case json.Number:
		value := numberValue(v)
		return spend(budget, numberSize(value), value)
	case string:
		if *budget < 2 {
			return attribute.Value{}, false, false
		}
		*budget -= 2
		s, cut := fitString(v, budget)
		return attribute.StringValue(s), cut, true
	case []any:
		if *budget < 2 {
			return attribute.Value{}, false, false
		}
		*budget -= 2
		items := make([]attribute.Value, 0, len(v))
		for i, item := range v {
			separator := min(i, 1)
			if *budget < separator {
				return attribute.SliceValue(items...), true, true
			}
			*budget -= separator
			value, cut, kept := fitValue(item, budget)
			if !kept {
				*budget += separator
				return attribute.SliceValue(items...), true, true
			}
			items = append(items, value)
			truncated = truncated || cut
		}
		return attribute.SliceValue(items...), truncated, true
	case map[string]any:
		if *budget < 2 {
			return attribute.Value{}, false, false
		}
		*budget -= 2
		keys := make([]string, 0, len(v))
		for key := range v {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		items := make([]attribute.KeyValue, 0, len(v))
		for i, key := range keys {
			cost := min(i, 1) + encodedSize(key) + len(":")
			if *budget < cost {
				return attribute.MapValue(items...), true, true
			}
			*budget -= cost
			value, cut, kept := fitValue(v[key], budget)
			if !kept {
				*budget += cost
				return attribute.MapValue(items...), true, true
			}
			items = append(items, attribute.KeyValue{Key: attribute.Key(key), Value: value})
			truncated = truncated || cut
		}
		return attribute.MapValue(items...), truncated, true
	}
	return attribute.Value{}, false, false
}

func spend(budget *int, cost int, value attribute.Value) (attribute.Value, bool, bool) {
	if *budget < cost {
		return attribute.Value{}, false, false
	}
	*budget -= cost
	return value, false, true
}

func numberSize(v attribute.Value) int {
	switch v.Type() {
	case attribute.INT64:
		return len(strconv.FormatInt(v.AsInt64(), 10))
	case attribute.FLOAT64:
		encoded, _ := json.Marshal(v.AsFloat64())
		return len(encoded)
	}
	return encodedSize(v.AsString())
}

// numberValue keeps a JSON number without changing it: a float64 only when its shortest decimal form is exactly the
// written number, the literal text when neither int64 nor float64 can carry it.
func numberValue(n json.Number) attribute.Value {
	if i, err := n.Int64(); err == nil {
		return attribute.Int64Value(i)
	}
	if f, err := n.Float64(); err == nil {
		written, wok := decimalOf(n.String())
		shortest, sok := decimalOf(strconv.FormatFloat(f, 'g', -1, 64))
		if wok && sok && written == shortest {
			return attribute.Float64Value(f)
		}
	}
	return attribute.StringValue(n.String())
}

type decimal struct {
	negative bool
	digits   string
	exponent int64
}

// decimalOf reads a JSON number literal with string operations only: the work is linear in its length whatever its
// exponent, because the literal comes from a caller. ok is false for an exponent beyond any float64.
func decimalOf(s string) (d decimal, ok bool) {
	if strings.HasPrefix(s, "-") {
		d.negative, s = true, s[1:]
	}
	mantissa, exp, hasExp := strings.Cut(strings.ToLower(s), "e")
	if hasExp {
		e, err := strconv.ParseInt(exp, 10, 32)
		if err != nil {
			return decimal{}, false
		}
		d.exponent = e
	}
	whole, fraction, _ := strings.Cut(mantissa, ".")
	digits := strings.TrimLeft(whole+fraction, "0")
	d.exponent -= int64(len(fraction))
	trimmed := strings.TrimRight(digits, "0")
	d.exponent += int64(len(digits) - len(trimmed))
	d.digits = trimmed
	if d.digits == "" {
		d.exponent = 0
	}
	return d, true
}

func encodedSize(s string) int {
	size := 2
	for i := 0; i < len(s); {
		cost, width := runeCost(s[i:])
		size += cost
		i += width
	}
	return size
}

func runeCost(s string) (cost, width int) {
	r, width := utf8.DecodeRuneInString(s)
	switch {
	case r == '"' || r == '\\' || r == '\b' || r == '\f' || r == '\n' || r == '\r' || r == '\t':
		return 2, width
	case r < 0x20 || r == 0x2028 || r == 0x2029 || (r == utf8.RuneError && width == 1):
		return 6, width
	}
	return width, width
}

func fitString(s string, budget *int) (string, bool) {
	for i := 0; i < len(s); {
		cost, width := runeCost(s[i:])
		if cost > *budget {
			*budget = 0
			return s[:i], true
		}
		*budget -= cost
		i += width
	}
	return s, false
}

type Event struct {
	Name       string
	Category   string
	Source     Source
	Time       time.Time
	Severity   log.Severity
	Attributes []attribute.KeyValue
	Content    []Content
}

// Emit sends the event to the OpenTelemetry LogRecord pipeline; it never blocks on a backend (the SDK batch queue
// drops on overflow) and writes nothing to stdout or slog. With a span in ctx the record carries its trace
// context. Content is only ever placed in the record Body.
func Emit(ctx context.Context, e Event) {
	logger := global.Logger(instrumentationName)
	var record log.Record
	record.SetEventName(e.Name)
	record.SetTimestamp(e.Time)
	if e.Time.IsZero() {
		record.SetTimestamp(time.Now())
	}
	record.SetSeverity(e.Severity)
	if e.Severity == 0 {
		record.SetSeverity(log.SeverityInfo)
	}
	record.AddAttributes(attribute.String(AttrCategory, e.Category))
	record.AddAttributes(e.Source.Attributes()...)
	record.AddAttributes(e.Attributes...)
	if len(e.Content) > 0 {
		fields := make([]attribute.KeyValue, 0, len(e.Content))
		record.AddAttributes(attribute.Int(ContentLimitAttr, MaxContentBytes))
		for _, c := range e.Content {
			fields = append(fields, attribute.KeyValue{Key: attribute.Key(c.Field), Value: c.value})
			record.AddAttributes(
				attribute.Int(ContentOriginalSizeAttr(c.Field), c.originalSize),
				attribute.Bool(ContentTruncatedAttr(c.Field), c.truncated),
			)
		}
		record.SetBody(attribute.MapValue(fields...))
	}
	logger.Emit(ctx, record)
}

func StartSpan(ctx context.Context, name, category string, source Source, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	attrs := append([]attribute.KeyValue{attribute.String(AttrCategory, category)}, source.Attributes()...)
	return otel.Tracer(instrumentationName).Start(ctx, name, trace.WithAttributes(append(attrs, attributes...)...))
}
