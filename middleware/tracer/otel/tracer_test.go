package tracer

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	otelTrace "go.opentelemetry.io/otel/trace"
	"go.zerohttp.dev/zerohttp/v2/trace"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestNew(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)

	otelTracer := provider.Tracer("test")
	tracer := mustNew(t, otelTracer)

	zhtest.AssertNotNil(t, tracer)
	zhtest.AssertNotNil(t, tracer.tracer)
}

func TestNew_Nil(t *testing.T) {
	tracer, err := New(nil)
	zhtest.AssertErrorIs(t, err, ErrNilTracer)
	zhtest.AssertTrue(t, tracer == nil)
}

func mustNew(t *testing.T, otelTracer otelTrace.Tracer) *Tracer {
	t.Helper()
	tracer, err := New(otelTracer)
	zhtest.AssertNoError(t, err)
	return tracer
}

func TestTracer_Start(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)

	otelTracer := provider.Tracer("test")
	tracer := mustNew(t, otelTracer)

	ctx := context.Background()
	_, span := tracer.Start(ctx, "test-span")

	zhtest.AssertNotNil(t, span)

	span.End()

	spans := exporter.GetSpans()
	zhtest.AssertEqual(t, 1, len(spans))
	zhtest.AssertEqual(t, "test-span", spans[0].Name)
}

func TestTracer_Start_AppliesOptionsAndContext(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)
	tracer := mustNew(t, provider.Tracer("test"))

	ctx, span := tracer.Start(context.Background(), "test-span",
		trace.WithAttributes(
			trace.String("http.method", "GET"),
			trace.Int("http.status_code", 200),
		),
	)

	// The zerohttp span must be available from the returned context.
	zhtest.AssertNotNil(t, trace.SpanFromContext(ctx))
	zhtest.AssertNotNil(t, span)

	span.End()

	spans := exporter.GetSpans()
	zhtest.AssertEqual(t, 1, len(spans))
	attrs := spans[0].Attributes
	zhtest.AssertEqual(t, attribute.StringValue("GET"), attrValue(attrs, "http.method"))
	zhtest.AssertEqual(t, attribute.Int64Value(200), attrValue(attrs, "http.status_code"))
}

func TestTracer_Start_LinksTraceparent(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)
	tracer := mustNew(t, provider.Tracer("test"))

	tc := trace.TraceContext{
		TraceID: "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:  "00f067aa0ba902b7",
		Flags:   1,
	}
	ctx := trace.ContextWithTraceContext(context.Background(), tc)

	_, span := tracer.Start(ctx, "child")
	span.End()

	spans := exporter.GetSpans()
	zhtest.AssertEqual(t, 1, len(spans))
	zhtest.AssertEqual(t, tc.TraceID, spans[0].SpanContext.TraceID().String())
	zhtest.AssertTrue(t, spans[0].Parent.IsRemote())
	zhtest.AssertEqual(t, tc.TraceID, spans[0].Parent.TraceID().String())
	zhtest.AssertEqual(t, tc.SpanID, spans[0].Parent.SpanID().String())
	zhtest.AssertTrue(t, spans[0].SpanContext.IsSampled())
}

func TestTracer_Start_KeepsActiveSpanAsParent(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)
	tracer := mustNew(t, provider.Tracer("test"))

	tc := trace.TraceContext{
		TraceID: "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:  "00f067aa0ba902b7",
		Flags:   1,
	}
	ctx := trace.ContextWithTraceContext(context.Background(), tc)

	parentCtx, parent := tracer.Start(ctx, "parent")
	_, child := tracer.Start(parentCtx, "child")
	child.End()
	parent.End()

	var parentSpan, childSpan tracetest.SpanStub
	for _, span := range exporter.GetSpans() {
		switch span.Name {
		case "parent":
			parentSpan = span
		case "child":
			childSpan = span
		}
	}
	zhtest.AssertNotNil(t, parentSpan)
	zhtest.AssertNotNil(t, childSpan)

	// The parent still joins the caller's trace.
	zhtest.AssertEqual(t, tc.TraceID, parentSpan.SpanContext.TraceID().String())
	zhtest.AssertTrue(t, parentSpan.Parent.IsRemote())

	// The child must stay parented to the active span, not to the incoming
	// caller's span context.
	zhtest.AssertEqual(t, tc.TraceID, childSpan.SpanContext.TraceID().String())
	zhtest.AssertFalse(t, childSpan.Parent.IsRemote())
	zhtest.AssertEqual(t, parentSpan.SpanContext.SpanID(), childSpan.Parent.SpanID())
}

func TestTracer_Start_IgnoresInvalidTraceContext(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)
	tracer := mustNew(t, provider.Tracer("test"))

	ctx := trace.ContextWithTraceContext(context.Background(), trace.TraceContext{
		TraceID: "not-hex",
		SpanID:  "nope",
	})

	_, span := tracer.Start(ctx, "root")
	span.End()

	spans := exporter.GetSpans()
	zhtest.AssertEqual(t, 1, len(spans))
	zhtest.AssertFalse(t, spans[0].Parent.IsValid())
}

func TestSpan_RecordError_AppliesOptions(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)
	tracer := mustNew(t, provider.Tracer("test"))

	_, span := tracer.Start(context.Background(), "test-span")
	span.RecordError(errors.New("boom"),
		trace.WithErrorAttributes(trace.String("error.type", "database")),
	)
	span.End()

	spans := exporter.GetSpans()
	zhtest.AssertEqual(t, 1, len(spans))
	zhtest.AssertEqual(t, 1, len(spans[0].Events))
	zhtest.AssertEqual(t, attribute.StringValue("database"), attrValue(spans[0].Events[0].Attributes, "error.type"))
}

func attrValue(attrs []attribute.KeyValue, key string) attribute.Value {
	for _, attr := range attrs {
		if string(attr.Key) == key {
			return attr.Value
		}
	}
	return attribute.Value{}
}

func TestSpan_End(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)

	otelTracer := provider.Tracer("test")
	tracer := mustNew(t, otelTracer)

	ctx := context.Background()
	_, span := tracer.Start(ctx, "test-span")
	span.End()

	spans := exporter.GetSpans()
	zhtest.AssertEqual(t, 1, len(spans))
}

func TestSpan_SetStatus(t *testing.T) {
	tests := []struct {
		name     string
		code     trace.Code
		desc     string
		expected codes.Code
	}{
		{
			name:     "ok status",
			code:     trace.CodeOk,
			desc:     "success",
			expected: codes.Ok,
		},
		{
			name:     "error status",
			code:     trace.CodeError,
			desc:     "failure",
			expected: codes.Error,
		},
		{
			name:     "unset status",
			code:     trace.CodeUnset,
			desc:     "",
			expected: codes.Unset,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exporter := tracetest.NewInMemoryExporter()
			provider := sdktrace.NewTracerProvider(
				sdktrace.WithSyncer(exporter),
			)

			otelTracer := provider.Tracer("test")
			tracer := mustNew(t, otelTracer)

			ctx := context.Background()
			_, span := tracer.Start(ctx, "test-span")
			span.SetStatus(tt.code, tt.desc)
			span.End()

			spans := exporter.GetSpans()
			zhtest.AssertEqual(t, 1, len(spans))
			zhtest.AssertEqual(t, tt.expected, spans[0].Status.Code)
		})
	}
}

func TestSpan_RecordError(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)

	otelTracer := provider.Tracer("test")
	tracer := mustNew(t, otelTracer)

	ctx := context.Background()
	_, span := tracer.Start(ctx, "test-span")

	testErr := errors.New("test error")
	span.RecordError(testErr)
	span.End()

	spans := exporter.GetSpans()
	zhtest.AssertEqual(t, 1, len(spans))

	s := spans[0]
	zhtest.AssertEqual(t, 1, len(s.Events))
	zhtest.AssertEqual(t, "exception", s.Events[0].Name)
}

func TestSpan_SetAttributes(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)

	otelTracer := provider.Tracer("test")
	tracer := mustNew(t, otelTracer)

	ctx := context.Background()
	_, span := tracer.Start(ctx, "test-span")

	span.SetAttributes(
		trace.String("string-attr", "value"),
		trace.Int("int-attr", 42),
		trace.Int64("int64-attr", 64),
		trace.Float64("float-attr", 3.14),
		trace.Bool("bool-attr", true),
	)
	span.End()

	spans := exporter.GetSpans()
	zhtest.AssertEqual(t, 1, len(spans))

	attrs := spans[0].Attributes
	expectedAttrs := map[string]attribute.Value{
		"string-attr": attribute.StringValue("value"),
		"int-attr":    attribute.Int64Value(42),
		"int64-attr":  attribute.Int64Value(64),
		"float-attr":  attribute.Float64Value(3.14),
		"bool-attr":   attribute.BoolValue(true),
	}

	for key, expected := range expectedAttrs {
		found := false
		for _, attr := range attrs {
			if string(attr.Key) == key {
				found = true
				zhtest.AssertEqual(t, expected, attr.Value)
				break
			}
		}
		zhtest.AssertTrue(t, found)
	}
}

func TestToOtelAttribute(t *testing.T) {
	tests := []struct {
		name     string
		attr     trace.Attribute
		expected attribute.KeyValue
	}{
		{
			name:     "string",
			attr:     trace.String("key", "value"),
			expected: attribute.String("key", "value"),
		},
		{
			name:     "int",
			attr:     trace.Int("key", 42),
			expected: attribute.Int("key", 42),
		},
		{
			name:     "int64",
			attr:     trace.Int64("key", 64),
			expected: attribute.Int64("key", 64),
		},
		{
			name:     "float64",
			attr:     trace.Float64("key", 3.14),
			expected: attribute.Float64("key", 3.14),
		},
		{
			name:     "bool",
			attr:     trace.Bool("key", true),
			expected: attribute.Bool("key", true),
		},
		{
			name:     "default",
			attr:     trace.Attribute{Key: "key", Value: struct{}{}},
			expected: attribute.String("key", ""),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := toOtelAttribute(tt.attr)
			zhtest.AssertEqual(t, tt.expected.Key, result.Key)
			zhtest.AssertEqual(t, tt.expected.Value, result.Value)
		})
	}
}

func TestTracer_RedactsSensitiveQueryAttributes(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)
	tracer := mustNew(t, provider.Tracer("test"))

	_, span := tracer.Start(context.Background(), "redact",
		trace.WithAttributes(
			trace.String("http.target",
				"/search?page=2&api_key=api-key-secret&apikey=apikey-secret"+
					"&token=token-secret&sig=sig-secret&client_secret=client-secret"),
			trace.String("http.url", "https://example.com/a?token=url-token-secret&x=1"),
			trace.String("url.full", "https://example.com/b?apikey=full-apikey-secret"),
			trace.String("url.query", "token=query-token-secret&page=3"),
			trace.String("custom.note", "api_key=not-a-request-target"),
		),
	)
	span.End()

	attrs := exporter.GetSpans()[0].Attributes
	target := attrValue(attrs, "http.target").AsString()
	for _, secret := range []string{
		"api-key-secret", "apikey-secret", "token-secret", "sig-secret", "client-secret",
	} {
		zhtest.AssertFalse(t, strings.Contains(target, secret))
	}
	zhtest.AssertTrue(t, strings.Contains(target, "page=2"))
	zhtest.AssertTrue(t, strings.Contains(target, "api_key=REDACTED"))
	zhtest.AssertTrue(t, strings.Contains(target, "apikey=REDACTED"))
	zhtest.AssertTrue(t, strings.Contains(target, "client_secret=REDACTED"))

	httpURL := attrValue(attrs, "http.url").AsString()
	zhtest.AssertFalse(t, strings.Contains(httpURL, "url-token-secret"))
	zhtest.AssertTrue(t, strings.Contains(httpURL, "x=1"))

	fullURL := attrValue(attrs, "url.full").AsString()
	zhtest.AssertFalse(t, strings.Contains(fullURL, "full-apikey-secret"))
	zhtest.AssertTrue(t, strings.Contains(fullURL, "apikey=REDACTED"))

	query := attrValue(attrs, "url.query").AsString()
	zhtest.AssertFalse(t, strings.Contains(query, "query-token-secret"))
	zhtest.AssertTrue(t, strings.Contains(query, "page=3"))

	// Attributes that are not request targets are not rewritten.
	zhtest.AssertEqual(t, "api_key=not-a-request-target", attrValue(attrs, "custom.note").AsString())
}

func TestRedactAttribute(t *testing.T) {
	tests := []struct {
		name string
		key  string
		in   string
		want string
	}{
		{
			name: "no sensitive values preserved",
			key:  "http.target",
			in:   "/search?page=2&q=api_key",
			want: "/search?page=2&q=api_key",
		},
		{
			name: "sensitive values redacted",
			key:  "http.target",
			in:   "/search?token=secret&page=2",
			want: "/search?page=2&token=REDACTED",
		},
		{
			name: "full URL",
			key:  "url.full",
			in:   "https://example.com/a?apikey=secret&x=1",
			want: "https://example.com/a?apikey=REDACTED&x=1",
		},
		{
			name: "bare query",
			key:  "url.query",
			in:   "api_key=secret&page=2",
			want: "api_key=REDACTED&page=2",
		},
		{
			name: "client secret",
			key:  "url.query",
			in:   "client_secret=secret&page=2",
			want: "client_secret=REDACTED&page=2",
		},
		{
			name: "malformed query dropped",
			key:  "http.target",
			in:   "/files?token=abc;def",
			want: "/files",
		},
		{
			name: "malformed bare query redacted",
			key:  "url.query",
			in:   "token=abc;def",
			want: "REDACTED",
		},
		{
			name: "target without query preserved",
			key:  "http.target",
			in:   "/files#section",
			want: "/files#section",
		},
		{
			name: "fragment after query preserved",
			key:  "http.target",
			in:   "/files?token=secret#section",
			want: "/files?token=REDACTED#section",
		},
		{
			name: "empty bare query preserved",
			key:  "url.query",
			in:   "",
			want: "",
		},
		{
			name: "benign bare query preserved",
			key:  "url.query",
			in:   "page=2&q=api_key",
			want: "page=2&q=api_key",
		},
		{
			name: "unrelated key untouched",
			key:  "custom.note",
			in:   "token=secret",
			want: "token=secret",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			zhtest.AssertEqual(t, tt.want, redactAttribute(tt.key, tt.in))
		})
	}
}

func TestToOtelCode(t *testing.T) {
	tests := []struct {
		name     string
		code     trace.Code
		expected codes.Code
	}{
		{
			name:     "ok",
			code:     trace.CodeOk,
			expected: codes.Ok,
		},
		{
			name:     "error",
			code:     trace.CodeError,
			expected: codes.Error,
		},
		{
			name:     "unset",
			code:     trace.CodeUnset,
			expected: codes.Unset,
		},
		{
			name:     "unknown",
			code:     trace.Code(999),
			expected: codes.Unset,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := toOtelCode(tt.code)
			zhtest.AssertEqual(t, tt.expected, result)
		})
	}
}
