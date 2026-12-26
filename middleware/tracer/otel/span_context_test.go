package tracer

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.zerohttp.dev/zerohttp/v2/trace"
)

func TestSpanContextAndTraceContextFromContext(t *testing.T) {
	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	tr, err := New(provider.Tracer("test"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, span := tr.Start(context.Background(), "op")
	otelSpan := trace.SpanFromContext(ctx).(*Span)
	sc := otelSpan.SpanContext()
	if !sc.Valid() {
		t.Fatalf("Span.SpanContext invalid: %+v", sc)
	}
	if sc.TraceID == "" || sc.SpanID == "" || !sc.Sampled() {
		t.Fatalf("Span.SpanContext = %+v", sc)
	}

	got, ok := TraceContextFromContext(ctx)
	if !ok {
		t.Fatal("TraceContextFromContext returned false")
	}
	if got != sc {
		t.Fatalf("TraceContextFromContext = %+v, want %+v", got, sc)
	}
	if _, ok := TraceContextFromContext(context.Background()); ok {
		t.Fatal("background context should not have trace context")
	}
	span.End()
}
