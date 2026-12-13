package tracer

import (
	"context"
	"errors"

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

// Span wraps an OpenTelemetry span for zerohttp.
type Span struct {
	span otelTrace.Span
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
		return attribute.String(attr.Key, v)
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
