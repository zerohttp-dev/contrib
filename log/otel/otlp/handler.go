package otlp

import (
	"context"
	"log/slog"

	otelTrace "go.opentelemetry.io/otel/trace"
	zhtrace "go.zerohttp.dev/zerohttp/v2/trace"
)

type handler struct {
	inner     slog.Handler
	minLevel  slog.Level
	extractor func(context.Context) (zhtrace.TraceContext, bool)
}

func (h *handler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= h.minLevel && h.inner.Enabled(ctx, level)
}

func (h *handler) Handle(ctx context.Context, record slog.Record) error {
	if !otelTrace.SpanContextFromContext(ctx).IsValid() && h.extractor != nil {
		if tc, ok := h.extractor(ctx); ok && tc.Valid() {
			if sc := spanContextFromTraceContext(tc); sc.IsValid() {
				ctx = otelTrace.ContextWithSpanContext(ctx, sc)
			}
		}
	}
	return h.inner.Handle(ctx, record)
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &handler{
		inner:     h.inner.WithAttrs(attrs),
		minLevel:  h.minLevel,
		extractor: h.extractor,
	}
}

func (h *handler) WithGroup(name string) slog.Handler {
	return &handler{
		inner:     h.inner.WithGroup(name),
		minLevel:  h.minLevel,
		extractor: h.extractor,
	}
}

func spanContextFromTraceContext(tc zhtrace.TraceContext) otelTrace.SpanContext {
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
	})
}
