package otlp

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	otelTrace "go.opentelemetry.io/otel/trace"
	zlog "go.zerohttp.dev/zerohttp/v2/log"
	zhtrace "go.zerohttp.dev/zerohttp/v2/trace"
)

type failingDetector struct{}

func (failingDetector) Detect(context.Context) (*resource.Resource, error) {
	return nil, errors.New("detector failed")
}

type captureExporter struct {
	mu            sync.Mutex
	records       []sdklog.Record
	shutdownErr   error
	shutdownCalls int
	exportCalls   int
}

func (e *captureExporter) Export(_ context.Context, records []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.exportCalls++
	for i := range records {
		e.records = append(e.records, records[i].Clone())
	}
	return nil
}

func (e *captureExporter) Shutdown(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.shutdownCalls++
	return e.shutdownErr
}

func (e *captureExporter) ForceFlush(context.Context) error { return nil }

func (e *captureExporter) captured() []sdklog.Record {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]sdklog.Record(nil), e.records...)
}

func hasAttr(r sdklog.Record, key string) bool {
	found := false
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		if string(kv.Key) == key {
			found = true
			return false
		}
		return true
	})
	return found
}

func hasAttrPrefix(r sdklog.Record, prefix string) bool {
	found := false
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		if len(kv.Key) >= len(prefix) && string(kv.Key)[:len(prefix)] == prefix {
			found = true
			return false
		}
		return true
	})
	return found
}

func TestConfigValidation(t *testing.T) {
	ctx := context.Background()
	if _, _, err := NewGRPC(ctx, Config{}); !errors.Is(err, ErrMissingServiceName) {
		t.Fatalf("missing service err = %v", err)
	}
	if _, _, err := NewGRPC(ctx, Config{ServiceName: "svc", Insecure: true, TLSConfig: &tls.Config{}}); !errors.Is(err, ErrConflictingTLS) {
		t.Fatalf("tls conflict err = %v", err)
	}
	if _, _, err := NewGRPC(ctx, Config{ServiceName: "svc", Compression: "zstd"}); err == nil {
		t.Fatal("invalid compression should fail")
	}
	if _, _, err := NewHTTP(ctx, Config{}); !errors.Is(err, ErrMissingServiceName) {
		t.Fatalf("http missing service err = %v", err)
	}
	if _, _, err := NewHTTP(ctx, Config{ServiceName: "svc", Insecure: true, TLSConfig: &tls.Config{}}); !errors.Is(err, ErrConflictingTLS) {
		t.Fatalf("http tls conflict err = %v", err)
	}
	if _, _, err := NewHTTP(ctx, Config{ServiceName: "svc", Compression: "zstd"}); err == nil {
		t.Fatal("http invalid compression should fail")
	}
}

func TestNewGRPCOptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	before := otel.GetLoggerProvider()
	t.Cleanup(func() { otel.SetLoggerProvider(before) })

	h, shutdown, err := NewGRPC(ctx, Config{
		ServiceName:        "test-service",
		EndpointURL:        "http://localhost:4317",
		Insecure:           true,
		Headers:            map[string]string{"x-test": "v"},
		Compression:        "gzip",
		ResourceAttributes: []attribute.KeyValue{attribute.String("deployment.environment", "test")},
		ScopeName:          "custom-scope",
		MinLevel:           slog.LevelWarn,
		ExportInterval:     time.Hour,
		ExportTimeout:      2 * time.Second,
		MaxQueueSize:       128,
		MaxExportBatchSize: 16,
		SetGlobalProvider:  true,
	})
	if err != nil {
		t.Fatalf("NewGRPC: %v", err)
	}
	if h == nil || shutdown == nil {
		t.Fatalf("handler/shutdown nil")
	}
	if otel.GetLoggerProvider() == before {
		t.Fatal("SetGlobalProvider did not install provider")
	}
	if err := shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func TestNewHTTPOptions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	h, shutdown, err := NewHTTP(context.Background(), Config{
		ServiceName:    "test-service",
		EndpointURL:    server.URL + "/v1/logs",
		Headers:        map[string]string{"x-test": "v"},
		Compression:    "none",
		ScopeName:      "custom-scope",
		MinLevel:       slog.LevelInfo,
		ExportInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewHTTP: %v", err)
	}
	slog.New(h).InfoContext(context.Background(), "hello")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func TestNewHTTPResourceDetectorError(t *testing.T) {
	_, _, err := NewHTTP(context.Background(), Config{
		ServiceName:       "svc",
		Endpoint:          "localhost:4318",
		Insecure:          true,
		ResourceDetectors: []resource.Detector{failingDetector{}},
	})
	if err == nil {
		t.Fatal("expected detector error")
	}
	var target error
	if !containsErr(err, "create resource") {
		target = err
		_ = target
		t.Fatalf("err = %v, want mention of create resource", err)
	}
}

func containsErr(err error, sub string) bool {
	return bytes.Contains([]byte(err.Error()), []byte(sub))
}

func TestBuildResourceOverride(t *testing.T) {
	res := resource.NewSchemaless(attribute.String("service.name", "explicit"))
	got, err := buildResource(context.Background(), Config{Resource: res})
	if err != nil || got != res {
		t.Fatalf("buildResource = %v, %v", got, err)
	}
	got, err = buildResource(context.Background(), Config{
		ServiceName:        "svc",
		ResourceAttributes: []attribute.KeyValue{attribute.String("k", "v")},
	})
	if err != nil || got == nil {
		t.Fatalf("buildResource attrs = %v, %v", got, err)
	}
}

func TestHandlerMinLevelFiltering(t *testing.T) {
	exp := &captureExporter{}
	h, shutdown, err := newHandler(context.Background(), Config{
		ServiceName: "svc",
		MinLevel:    slog.LevelWarn,
	}, exp)
	if err != nil {
		t.Fatalf("newHandler: %v", err)
	}
	logger := slog.New(h)
	ctx := context.Background()
	logger.DebugContext(ctx, "debug")
	logger.InfoContext(ctx, "info")
	logger.WarnContext(ctx, "warn")
	logger.ErrorContext(ctx, "error")
	if err := shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	records := exp.captured()
	if len(records) != 2 {
		t.Fatalf("exported records = %d, want 2", len(records))
	}
	if records[0].SeverityText() == "" {
		t.Fatal("severity text missing")
	}
}

func TestHandlerTraceBridgeNativeSpan(t *testing.T) {
	exp := &captureExporter{}
	extractorCalls := 0
	h, shutdown, err := newHandler(context.Background(), Config{
		ServiceName: "svc",
		TraceContextExtractor: func(context.Context) (zhtrace.TraceContext, bool) {
			extractorCalls++
			return zhtrace.TraceContext{}, false
		},
	}, exp)
	if err != nil {
		t.Fatalf("newHandler: %v", err)
	}
	traceID, _ := otelTrace.TraceIDFromHex("0123456789abcdef0123456789abcdef")
	spanID, _ := otelTrace.SpanIDFromHex("0123456789abcdef")
	sc := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: otelTrace.FlagsSampled,
	})
	ctx := otelTrace.ContextWithSpanContext(context.Background(), sc)
	slog.New(h).InfoContext(ctx, "with native span")
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if extractorCalls != 0 {
		t.Fatalf("extractor called %d times for native span", extractorCalls)
	}
	records := exp.captured()
	if len(records) != 1 {
		t.Fatalf("records = %d", len(records))
	}
	r := records[0]
	if r.TraceID() != traceID || r.SpanID() != spanID || r.TraceFlags() != otelTrace.FlagsSampled {
		t.Fatalf("record trace = %v/%v/%v", r.TraceID(), r.SpanID(), r.TraceFlags())
	}
}

func TestHandlerTraceBridgeZerohttpContext(t *testing.T) {
	exp := &captureExporter{}
	h, shutdown, err := newHandler(context.Background(), Config{ServiceName: "svc"}, exp)
	if err != nil {
		t.Fatalf("newHandler: %v", err)
	}
	tc := zhtrace.TraceContext{
		TraceID:    "11111111111111111111111111111111",
		SpanID:     "2222222222222222",
		Flags:      1,
		TraceState: "vendor=value",
	}
	ctx := zhtrace.ContextWithSpanContext(context.Background(), tc)
	logger := slog.New(h).With("k", "v").WithGroup("grp")
	logger.InfoContext(ctx, "with zerohttp trace", "x", 1)
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	records := exp.captured()
	if len(records) != 1 {
		t.Fatalf("records = %d", len(records))
	}
	wantTrace, _ := otelTrace.TraceIDFromHex(tc.TraceID)
	wantSpan, _ := otelTrace.SpanIDFromHex(tc.SpanID)
	r := records[0]
	if r.TraceID() != wantTrace || r.SpanID() != wantSpan || r.TraceFlags() != otelTrace.TraceFlags(1) {
		t.Fatalf("record trace = %v/%v/%v", r.TraceID(), r.SpanID(), r.TraceFlags())
	}
	if !hasAttr(r, "k") || !hasAttrPrefix(r, "grp") {
		var keys []string
		r.WalkAttributes(func(kv attribute.KeyValue) bool {
			keys = append(keys, string(kv.Key))
			return true
		})
		t.Fatalf("slog attributes missing: %v", keys)
	}
	// Trace fields are native OTLP record fields, not duplicated attributes.
	if hasAttr(r, "trace_id") || hasAttr(r, "span_id") {
		t.Fatal("trace fields duplicated as attributes")
	}
}

func TestHandlerCustomTraceExtractor(t *testing.T) {
	exp := &captureExporter{}
	tc := zhtrace.TraceContext{
		TraceID: "33333333333333333333333333333333",
		SpanID:  "4444444444444444",
		Flags:   1,
	}
	calls := 0
	h, shutdown, err := newHandler(context.Background(), Config{
		ServiceName: "svc",
		TraceContextExtractor: func(context.Context) (zhtrace.TraceContext, bool) {
			calls++
			return tc, true
		},
	}, exp)
	if err != nil {
		t.Fatalf("newHandler: %v", err)
	}
	slog.New(h).Info("msg")
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if calls != 1 {
		t.Fatalf("extractor calls = %d", calls)
	}
	r := exp.captured()[0]
	wantTrace, _ := otelTrace.TraceIDFromHex(tc.TraceID)
	wantSpan, _ := otelTrace.SpanIDFromHex(tc.SpanID)
	if r.TraceID() != wantTrace || r.SpanID() != wantSpan {
		t.Fatalf("trace = %v/%v", r.TraceID(), r.SpanID())
	}
}

func TestHandlerInvalidExtractorResultLeavesTraceEmpty(t *testing.T) {
	exp := &captureExporter{}
	h, shutdown, err := newHandler(context.Background(), Config{
		ServiceName: "svc",
		TraceContextExtractor: func(context.Context) (zhtrace.TraceContext, bool) {
			return zhtrace.TraceContext{TraceID: "bad"}, true
		},
	}, exp)
	if err != nil {
		t.Fatalf("newHandler: %v", err)
	}
	slog.New(h).Info("msg")
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if r := exp.captured()[0]; r.TraceID().IsValid() || r.SpanID().IsValid() {
		t.Fatalf("trace should be empty: %v/%v", r.TraceID(), r.SpanID())
	}
}

func TestHandlerWithAttrsAndGroupPreserveBridge(t *testing.T) {
	exp := &captureExporter{}
	h, shutdown, err := newHandler(context.Background(), Config{ServiceName: "svc"}, exp)
	if err != nil {
		t.Fatalf("newHandler: %v", err)
	}
	tc := zhtrace.TraceContext{
		TraceID: "55555555555555555555555555555555",
		SpanID:  "6666666666666666",
		Flags:   1,
	}
	ctx := zhtrace.ContextWithSpanContext(context.Background(), tc)
	slog.New(h).With("a", 1).WithGroup("g").With("b", 2).InfoContext(ctx, "msg")
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	r := exp.captured()[0]
	wantTrace, _ := otelTrace.TraceIDFromHex(tc.TraceID)
	if r.TraceID() != wantTrace {
		t.Fatalf("trace lost through WithAttrs/WithGroup: %v", r.TraceID())
	}
}

func TestHandlerShutdownIdempotentAndError(t *testing.T) {
	exp := &captureExporter{shutdownErr: errors.New("shutdown failed")}
	_, shutdown, err := newHandler(context.Background(), Config{ServiceName: "svc"}, exp)
	if err != nil {
		t.Fatalf("newHandler: %v", err)
	}
	first := shutdown(context.Background())
	second := shutdown(context.Background())
	if first == nil || second == nil {
		t.Fatalf("shutdown errors = %v, %v", first, second)
	}
	if first.Error() != second.Error() {
		t.Fatalf("shutdown errors differ: %v vs %v", first, second)
	}
	if exp.shutdownCalls != 1 {
		t.Fatalf("exporter shutdown calls = %d", exp.shutdownCalls)
	}
}

func TestCompositionFanoutNoDuplicateTraceAttributes(t *testing.T) {
	exp := &captureExporter{}
	otlpHandler, shutdown, err := newHandler(context.Background(), Config{ServiceName: "svc"}, exp)
	if err != nil {
		t.Fatalf("newHandler: %v", err)
	}
	var jsonBuf bytes.Buffer
	jsonHandler := slog.NewJSONHandler(&jsonBuf, nil)
	logger := slog.New(zlog.NewFanoutHandler(
		otlpHandler,
		zlog.NewTraceHandler(jsonHandler, zlog.WithTraceContextExtractor(func(ctx context.Context) (zhtrace.TraceContext, bool) {
			return zhtrace.SpanContextFromContext(ctx)
		})),
	))
	tc := zhtrace.TraceContext{
		TraceID: "77777777777777777777777777777777",
		SpanID:  "8888888888888888",
		Flags:   1,
	}
	ctx := zhtrace.ContextWithSpanContext(context.Background(), tc)
	logger.InfoContext(ctx, "msg")
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	records := exp.captured()
	if len(records) != 1 {
		t.Fatalf("otlp records = %d", len(records))
	}
	wantTrace, _ := otelTrace.TraceIDFromHex(tc.TraceID)
	if records[0].TraceID() != wantTrace {
		t.Fatalf("otlp trace = %v", records[0].TraceID())
	}
	if hasAttr(records[0], "trace_id") || hasAttr(records[0], "span_id") {
		t.Fatal("OTLP branch got trace attributes duplicate")
	}
	if !bytes.Contains(jsonBuf.Bytes(), []byte(tc.TraceID)) || !bytes.Contains(jsonBuf.Bytes(), []byte(tc.SpanID)) {
		t.Fatalf("JSON branch missing trace fields: %s", jsonBuf.String())
	}
}

func TestNewGRPCResourceDetectorError(t *testing.T) {
	_, _, err := NewGRPC(context.Background(), Config{
		ServiceName:       "svc",
		Endpoint:          "localhost:4317",
		Insecure:          true,
		ResourceDetectors: []resource.Detector{failingDetector{}},
	})
	if err == nil || !strings.Contains(err.Error(), "detector failed") {
		t.Fatalf("resource detector err = %v", err)
	}
}

type staticDetector struct{}

func (staticDetector) Detect(context.Context) (*resource.Resource, error) {
	return resource.NewSchemaless(attribute.String("detector", "ok")), nil
}

func TestNewOptionsAdditionalBranches(t *testing.T) {
	shortCtx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 50*time.Millisecond)
	}
	h, shutdown, err := NewHTTP(context.Background(), Config{
		ServiceName: "svc",
		Endpoint:    "localhost:4318",
		Insecure:    true,
		Compression: "gzip",
	})
	if err != nil || h == nil {
		t.Fatalf("NewHTTP endpoint/gzip: %v", err)
	}
	ctx, cancel := shortCtx()
	_ = shutdown(ctx)
	cancel()

	h, shutdown, err = NewHTTP(context.Background(), Config{
		ServiceName: "svc",
		Endpoint:    "localhost:4318",
		TLSConfig:   &tls.Config{},
	})
	if err != nil || h == nil {
		t.Fatalf("NewHTTP tls: %v", err)
	}
	ctx, cancel = shortCtx()
	_ = shutdown(ctx)
	cancel()

	h, shutdown, err = NewGRPC(context.Background(), Config{
		ServiceName:       "svc",
		Endpoint:          "localhost:4317",
		TLSConfig:         &tls.Config{},
		ResourceDetectors: []resource.Detector{staticDetector{}},
	})
	if err != nil || h == nil {
		t.Fatalf("NewGRPC tls/detector: %v", err)
	}
	ctx, cancel = shortCtx()
	_ = shutdown(ctx)
	cancel()
}

func TestNewHandlerResourceError(t *testing.T) {
	_, _, err := newHandler(context.Background(), Config{
		ServiceName:       "svc",
		ResourceDetectors: []resource.Detector{failingDetector{}},
	}, &captureExporter{})
	if err == nil || !strings.Contains(err.Error(), "detector failed") {
		t.Fatalf("resource detector err = %v", err)
	}
}

func TestSpanContextFromTraceContextInvalid(t *testing.T) {
	if spanContextFromTraceContext(zhtrace.TraceContext{
		TraceID: "bad",
		SpanID:  "0123456789abcdef",
	}).IsValid() {
		t.Fatal("invalid trace ID produced valid span context")
	}
	if spanContextFromTraceContext(zhtrace.TraceContext{
		TraceID: "0123456789abcdef0123456789abcdef",
		SpanID:  "bad",
	}).IsValid() {
		t.Fatal("invalid span ID produced valid span context")
	}
}
