package tracer

import (
	"context"
	"errors"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otelTrace "go.opentelemetry.io/otel/trace"
	"go.zerohttp.dev/zerohttp/v2/trace"
)

// ErrNilTracer is returned by New when tracer is nil.
var ErrNilTracer = errors.New("tracer: nil OpenTelemetry tracer")

// Tracer wraps OpenTelemetry tracer for zerohttp.
type Tracer struct {
	tracer otelTrace.Tracer
}

// New creates a new Tracer wrapping the provided OpenTelemetry tracer.
// It returns ErrNilTracer when tracer is nil.
func New(tracer otelTrace.Tracer) (*Tracer, error) {
	if tracer == nil {
		return nil, ErrNilTracer
	}
	return &Tracer{tracer: tracer}, nil
}

// Start creates a new span and returns the updated context.
//
// If ctx carries a zerohttp trace context (for example the one extracted from
// an incoming traceparent header by zerohttp's tracer middleware) and has no
// active OpenTelemetry span, the trace context is converted to an
// OpenTelemetry remote parent so the new span joins the caller's trace. When
// ctx already carries an active span, that span stays the parent; otherwise a
// nested Start would detach the child from its actual parent and re-parent it
// to the incoming caller. Attributes supplied through trace.WithAttributes are
// applied to the span, and the returned context contains both the
// OpenTelemetry span and the zerohttp span.
func (t *Tracer) Start(ctx context.Context, name string, opts ...trace.SpanOption) (context.Context, trace.Span) {
	if !otelTrace.SpanContextFromContext(ctx).IsValid() {
		if tc, ok := trace.TraceContextFromContext(ctx); ok {
			if sc := spanContextFromTraceContext(tc); sc.IsValid() {
				ctx = otelTrace.ContextWithSpanContext(ctx, sc)
			}
		}
	}

	ctx, otelSpan := t.tracer.Start(ctx, name)
	if attrs := trace.AttributesFromSpanOptions(opts...); len(attrs) > 0 {
		otelSpan.SetAttributes(toOtelAttributes(attrs)...)
	}

	span := &Span{span: otelSpan}
	return trace.ContextWithSpan(ctx, span), span
}

// spanContextFromTraceContext converts a W3C trace context into an
// OpenTelemetry remote span context.
func spanContextFromTraceContext(tc trace.TraceContext) otelTrace.SpanContext {
	if !tc.Valid() {
		return otelTrace.SpanContext{}
	}
	traceID, err := otelTrace.TraceIDFromHex(tc.TraceID)
	if err != nil {
		return otelTrace.SpanContext{}
	}
	spanID, err := otelTrace.SpanIDFromHex(tc.SpanID)
	if err != nil {
		return otelTrace.SpanContext{}
	}
	traceState, _ := otelTrace.ParseTraceState(tc.TraceState)
	return otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: otelTrace.TraceFlags(tc.Flags),
		TraceState: traceState,
		Remote:     true,
	})
}

// TraceContextFromContext reads the active OpenTelemetry span context from ctx
// and converts it to a zerohttp TraceContext. It returns false when ctx has no
// valid OTel span.
func TraceContextFromContext(ctx context.Context) (trace.TraceContext, bool) {
	sc := otelTrace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return trace.TraceContext{}, false
	}
	return trace.TraceContext{
		TraceID:    sc.TraceID().String(),
		SpanID:     sc.SpanID().String(),
		Flags:      byte(sc.TraceFlags()),
		TraceState: sc.TraceState().String(),
	}, true
}

// Span wraps an OpenTelemetry span for zerohttp.
type Span struct {
	span otelTrace.Span
}

// SpanContext returns the trace context of the wrapped OpenTelemetry span.
func (s *Span) SpanContext() trace.TraceContext {
	sc := s.span.SpanContext()
	return trace.TraceContext{
		TraceID:    sc.TraceID().String(),
		SpanID:     sc.SpanID().String(),
		Flags:      byte(sc.TraceFlags()),
		TraceState: sc.TraceState().String(),
	}
}

// End completes the span.
func (s *Span) End() { s.span.End() }

// SetStatus sets the status of the span.
func (s *Span) SetStatus(code trace.Code, desc string) { s.span.SetStatus(toOtelCode(code), desc) }

// RecordError records an error as an exception on the span.
func (s *Span) RecordError(err error, opts ...trace.ErrorOption) {
	var otelOpts []otelTrace.EventOption
	if attrs := trace.AttributesFromErrorOptions(opts...); len(attrs) > 0 {
		otelOpts = append(otelOpts, otelTrace.WithAttributes(toOtelAttributes(attrs)...))
	}
	s.span.RecordError(err, otelOpts...)
}

// SetAttributes adds attributes to the span.
func (s *Span) SetAttributes(attrs ...trace.Attribute) {
	for _, attr := range attrs {
		s.span.SetAttributes(toOtelAttribute(attr))
	}
}

func toOtelAttributes(attrs []trace.Attribute) []attribute.KeyValue {
	out := make([]attribute.KeyValue, len(attrs))
	for i, attr := range attrs {
		out[i] = toOtelAttribute(attr)
	}
	return out
}

func toOtelAttribute(attr trace.Attribute) attribute.KeyValue {
	switch v := attr.Value.(type) {
	case string:
		return attribute.String(attr.Key, redactAttribute(attr.Key, v))
	case int:
		return attribute.Int(attr.Key, v)
	case int64:
		return attribute.Int64(attr.Key, v)
	case float64:
		return attribute.Float64(attr.Key, v)
	case bool:
		return attribute.Bool(attr.Key, v)
	default:
		return attribute.String(attr.Key, "")
	}
}

const redactedQueryValue = "REDACTED"

// sensitiveQueryParameters are query parameter names whose values carry
// credentials. The set mirrors the core tracer's signature parameters and adds
// common API key and token spellings that core releases do not cover. The
// check is case-insensitive.
var sensitiveQueryParameters = map[string]struct{}{
	"access_token":         {},
	"api_key":              {},
	"apikey":               {},
	"client_secret":        {},
	"id_token":             {},
	"refresh_token":        {},
	"sig":                  {},
	"signature":            {},
	"token":                {},
	"x-amz-credential":     {},
	"x-amz-security-token": {},
	"x-amz-signature":      {},
	"x-hmac-credential":    {},
	"x-hmac-signature":     {},
}

// isRequestTargetAttribute reports whether key carries a request URI whose
// query values may hold credentials. It covers the core tracer's
// "http.target" attribute and the common OpenTelemetry URL conventions.
func isRequestTargetAttribute(key string) bool {
	switch strings.ToLower(key) {
	case "http.target", "http.url", "url.full":
		return true
	default:
		return false
	}
}

// redactAttribute masks credential-carrying query parameters before an
// attribute is exported. Core's tracer redacts its own list, but this adapter
// must also cover attributes set directly by application instrumentation and
// credentials such as api_key, apikey, and token that older core releases do
// not redact.
func redactAttribute(key, value string) string {
	switch strings.ToLower(key) {
	case "url.query":
		return redactQuery(value)
	default:
		if isRequestTargetAttribute(key) {
			return redactTarget(value)
		}
		return value
	}
}

// redactTarget redacts sensitive query parameter values in a request target or
// URL. A malformed query is reduced to its path, matching the core tracer, so
// a partially parsed secret cannot leak. Values without sensitive parameters
// are returned unchanged.
func redactTarget(raw string) string {
	base, query, fragment := splitTarget(raw)
	if query == "" {
		return raw
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return base + fragment
	}
	if !redactValues(values) {
		return raw
	}
	return base + "?" + values.Encode() + fragment
}

// redactQuery redacts sensitive values in a bare query string, such as the
// OpenTelemetry url.query attribute.
func redactQuery(raw string) string {
	if raw == "" {
		return raw
	}
	values, err := url.ParseQuery(raw)
	if err != nil {
		return redactedQueryValue
	}
	if !redactValues(values) {
		return raw
	}
	return values.Encode()
}

// redactValues replaces every sensitive value in values and reports whether
// anything changed.
func redactValues(values url.Values) bool {
	changed := false
	for key := range values {
		if _, ok := sensitiveQueryParameters[strings.ToLower(key)]; !ok {
			continue
		}
		values[key] = []string{redactedQueryValue}
		changed = true
	}
	return changed
}

// splitTarget splits raw into its pre-query part, query, and fragment. It
// accepts a request target, a full URL, or a bare query string.
func splitTarget(raw string) (base, query, fragment string) {
	base = raw
	if before, after, ok := strings.Cut(raw, "?"); ok {
		base, query = before, after
	}
	if i := strings.IndexByte(query, '#'); i >= 0 {
		fragment, query = query[i:], query[:i]
	} else if i := strings.IndexByte(base, '#'); i >= 0 {
		fragment, base = base[i:], base[:i]
	}
	return base, query, fragment
}

func toOtelCode(code trace.Code) codes.Code {
	switch code {
	case trace.CodeOk:
		return codes.Ok
	case trace.CodeError:
		return codes.Error
	default:
		return codes.Unset
	}
}
