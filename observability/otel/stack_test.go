package otelstack

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
	logspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	otlplog "go.zerohttp.dev/contrib/log/otel/otlp/v2"
	otlpmetrics "go.zerohttp.dev/contrib/metrics/otel/otlp/v2"
	otelregistry "go.zerohttp.dev/contrib/metrics/otel/registry/v2"
	otelmetrics "go.zerohttp.dev/contrib/metrics/otel/v2"
	zcotlp "go.zerohttp.dev/contrib/middleware/tracer/otel/otlp/v2"
	oteltracer "go.zerohttp.dev/contrib/middleware/tracer/otel/v2"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
	"google.golang.org/grpc"
)

type testContextKey struct{}

func stub[T any](t *testing.T, target *T, replacement T) {
	t.Helper()
	previous := *target
	*target = replacement
	t.Cleanup(func() { *target = previous })
}

func TestNewDisabled(t *testing.T) {
	var nilCtx context.Context
	var buf bytes.Buffer
	stack, err := New(nilCtx, Config{
		LogLevel:  slog.LevelWarn,
		LogWriter: &buf,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if stack.Logger == nil {
		t.Fatal("Logger is nil")
	}
	if stack.Tracer != nil || stack.Observer != nil || stack.Registry != nil || stack.MeterProvider != nil {
		t.Fatalf("disabled stack has providers: %+v", stack)
	}
	if err := stack.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	stack.Logger.Info("hidden")
	if buf.Len() != 0 {
		t.Fatalf("info record was not filtered: %q", buf.String())
	}

	traceID, err := oteltrace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	if err != nil {
		t.Fatalf("TraceIDFromHex: %v", err)
	}
	spanID, err := oteltrace.SpanIDFromHex("0102030405060708")
	if err != nil {
		t.Fatalf("SpanIDFromHex: %v", err)
	}
	ctx := oteltrace.ContextWithSpanContext(context.Background(), oteltrace.NewSpanContext(oteltrace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: oteltrace.FlagsSampled,
	}))
	stack.Logger.WarnContext(ctx, "visible", "answer", 42)

	out := buf.String()
	for _, want := range []string{
		`"msg":"visible"`,
		`"answer":42`,
		`"trace_id":"0102030405060708090a0b0c0d0e0f10"`,
		`"span_id":"0102030405060708"`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("log output %q does not contain %q", out, want)
		}
	}
}

func TestNewDisabledDefaultWriter(t *testing.T) {
	stack, err := New(context.Background(), Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if stack.Logger == nil {
		t.Fatal("Logger is nil")
	}
	if err := stack.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func TestNormalizeProtocol(t *testing.T) {
	tests := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "", want: "grpc"},
		{in: "grpc", want: "grpc"},
		{in: " GRPC ", want: "grpc"},
		{in: "http", want: "http"},
		{in: " HTTP ", want: "http"},
		{in: "udp", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			got, err := normalizeProtocol(tc.in)
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), "unsupported protocol") {
					t.Fatalf("normalizeProtocol(%q) error = %v", tc.in, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("normalizeProtocol(%q): %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("normalizeProtocol(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestNewInvalidProtocol(t *testing.T) {
	stack, err := New(context.Background(), Config{
		Enabled:     true,
		ServiceName: "test",
		Protocol:    "udp",
		LogWriter:   io.Discard,
	})
	if err == nil || !strings.Contains(err.Error(), "unsupported protocol") {
		t.Fatalf("New error = %v, want unsupported protocol", err)
	}
	if stack != nil {
		t.Fatalf("stack = %+v, want nil", stack)
	}
}

func TestDefaultInstanceID(t *testing.T) {
	stub(t, &lookupHostname, func() (string, error) { return "host-1", nil })
	if got := defaultInstanceID(); got != "host-1" {
		t.Fatalf("defaultInstanceID() = %q, want host-1", got)
	}

	stub(t, &lookupHostname, func() (string, error) { return "", errors.New("unavailable") })
	if got := defaultInstanceID(); !strings.HasPrefix(got, "pid-") {
		t.Fatalf("defaultInstanceID() = %q, want pid fallback", got)
	}

	stub(t, &lookupHostname, func() (string, error) { return "", nil })
	if got := defaultInstanceID(); !strings.HasPrefix(got, "pid-") {
		t.Fatalf("defaultInstanceID() = %q, want pid fallback for empty hostname", got)
	}
}

func TestStackResourceAttributes(t *testing.T) {
	stub(t, &lookupHostname, func() (string, error) { return "host-1", nil })
	attrs := stackResourceAttributes(Config{
		ResourceAttributes: []attribute.KeyValue{attribute.String("deployment.environment", "test")},
	})
	if got := attrValue(attrs, "service.instance.id"); got != "host-1" {
		t.Fatalf("service.instance.id = %q, want host-1", got)
	}
	if got := attrValue(attrs, "deployment.environment"); got != "test" {
		t.Fatalf("deployment.environment = %q, want test", got)
	}

	attrs = stackResourceAttributes(Config{
		ServiceInstanceID:  "explicit",
		ResourceAttributes: []attribute.KeyValue{attribute.String("service.instance.id", "ignored")},
	})
	if got := attrValue(attrs, "service.instance.id"); got != "explicit" {
		t.Fatalf("service.instance.id = %q, want explicit", got)
	}
}

func TestNewLogHandlerError(t *testing.T) {
	for _, protocol := range []string{"grpc", "http"} {
		t.Run(protocol, func(t *testing.T) {
			stack, err := New(context.Background(), Config{
				Enabled:   true,
				Protocol:  protocol,
				Endpoint:  "127.0.0.1:1",
				LogWriter: io.Discard,
			})
			if err == nil {
				t.Fatal("expected missing service name error")
			}
			if stack != nil {
				t.Fatalf("stack = %+v, want nil", stack)
			}
			if !errors.Is(err, otlplog.ErrMissingServiceName) {
				t.Fatalf("error = %v, want ErrMissingServiceName", err)
			}
			if !strings.Contains(err.Error(), "create log handler") {
				t.Fatalf("error = %v, want create log handler context", err)
			}
		})
	}
}

func TestNewSetupErrorsCleanup(t *testing.T) {
	errBoom := errors.New("boom")
	base := Config{
		Enabled:     true,
		ServiceName: "test",
		LogWriter:   io.Discard,
	}

	t.Run("tracer", func(t *testing.T) {
		var logCalls int
		installSuccessStubs(t, &logCalls, new(int))
		stub(t, &createTracer, func(context.Context, string, zcotlp.Config) (*oteltracer.Tracer, func(context.Context) error, error) {
			return nil, nil, errBoom
		})
		stack, err := New(context.Background(), base)
		if !errors.Is(err, errBoom) || stack != nil {
			t.Fatalf("New = (%v, %v), want nil, boom", stack, err)
		}
		if logCalls != 1 {
			t.Fatalf("log shutdown calls = %d, want 1", logCalls)
		}
	})

	t.Run("metrics provider", func(t *testing.T) {
		var logCalls, traceCalls int
		installSuccessStubs(t, &logCalls, &traceCalls)
		stub(t, &createMetricsProvider, func(context.Context, string, otlpmetrics.Config) (*otlpmetrics.Provider, error) {
			return nil, errBoom
		})
		stack, err := New(context.Background(), base)
		if !errors.Is(err, errBoom) || stack != nil {
			t.Fatalf("New = (%v, %v), want nil, boom", stack, err)
		}
		if logCalls != 1 || traceCalls != 1 {
			t.Fatalf("shutdown calls = log %d, trace %d; want 1 each", logCalls, traceCalls)
		}
	})

	t.Run("observer", func(t *testing.T) {
		var logCalls, traceCalls int
		installSuccessStubs(t, &logCalls, &traceCalls)
		stub(t, &createObserver, func(otelmetrics.Config) (zhmetrics.RequestObserver, error) {
			return nil, errBoom
		})
		stack, err := New(context.Background(), base)
		if !errors.Is(err, errBoom) || stack != nil {
			t.Fatalf("New = (%v, %v), want nil, boom", stack, err)
		}
		if logCalls != 1 || traceCalls != 1 {
			t.Fatalf("shutdown calls = log %d, trace %d; want 1 each", logCalls, traceCalls)
		}
	})

	t.Run("registry", func(t *testing.T) {
		var logCalls, traceCalls int
		installSuccessStubs(t, &logCalls, &traceCalls)
		stub(t, &createObserver, func(otelmetrics.Config) (zhmetrics.RequestObserver, error) {
			return nil, nil
		})
		stub(t, &createRegistry, func(otelregistry.RegistryConfig) (*otelregistry.Registry, error) {
			return nil, errBoom
		})
		stack, err := New(context.Background(), base)
		if !errors.Is(err, errBoom) || stack != nil {
			t.Fatalf("New = (%v, %v), want nil, boom", stack, err)
		}
		if logCalls != 1 || traceCalls != 1 {
			t.Fatalf("shutdown calls = log %d, trace %d; want 1 each", logCalls, traceCalls)
		}
	})
}

func installSuccessStubs(t *testing.T, logCalls, traceCalls *int) {
	t.Helper()
	stub(t, &createLogHandler, func(context.Context, string, otlplog.Config) (slog.Handler, func(context.Context) error, error) {
		return slog.NewTextHandler(io.Discard, nil), func(context.Context) error {
			*logCalls++
			return nil
		}, nil
	})
	stub(t, &createTracer, func(context.Context, string, zcotlp.Config) (*oteltracer.Tracer, func(context.Context) error, error) {
		return &oteltracer.Tracer{}, func(context.Context) error {
			*traceCalls++
			return nil
		}, nil
	})
	stub(t, &createMetricsProvider, func(context.Context, string, otlpmetrics.Config) (*otlpmetrics.Provider, error) {
		return &otlpmetrics.Provider{}, nil
	})
}

func TestStackShutdown(t *testing.T) {
	var nilStack *Stack
	if err := nilStack.Shutdown(context.Background()); err != nil {
		t.Fatalf("nil stack Shutdown: %v", err)
	}

	errOne := errors.New("one")
	errTwo := errors.New("two")
	calls := 0
	ctx := context.WithValue(context.Background(), testContextKey{}, "value")
	stack := &Stack{}
	stack.addShutdown(func(got context.Context) error {
		calls++
		if got.Value(testContextKey{}) != "value" {
			t.Fatal("shutdown context not propagated")
		}
		return errOne
	})
	stack.addShutdown(func(context.Context) error {
		calls++
		return nil
	})
	stack.addShutdown(func(context.Context) error {
		calls++
		return errTwo
	})

	err := stack.Shutdown(ctx)
	if !errors.Is(err, errOne) || !errors.Is(err, errTwo) {
		t.Fatalf("Shutdown error = %v, want joined one and two", err)
	}
	if calls != 3 {
		t.Fatalf("shutdown calls = %d, want 3", calls)
	}
	if err := stack.Shutdown(context.Background()); !errors.Is(err, errOne) || !errors.Is(err, errTwo) {
		t.Fatalf("repeated Shutdown error = %v", err)
	}
	if calls != 3 {
		t.Fatalf("repeated shutdown calls = %d, want 3", calls)
	}

	closeStack := &Stack{}
	closeStack.addShutdown(func(context.Context) error { return errOne })
	if err := closeStack.Close(); !errors.Is(err, errOne) {
		t.Fatalf("Close error = %v, want one", err)
	}
}

func TestNewEnabledGRPC(t *testing.T) {
	endpoint, collector := startOTLPCollector(t)
	var buf bytes.Buffer
	stack, err := New(context.Background(), Config{
		Enabled:            true,
		ServiceName:        "stack-test",
		ServiceInstanceID:  "stack-instance",
		Endpoint:           endpoint,
		Insecure:           true,
		ExportInterval:     50 * time.Millisecond,
		LogWriter:          &buf,
		ResourceAttributes: []attribute.KeyValue{attribute.String("deployment.environment", "test")},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if stack.Logger == nil || stack.Tracer == nil || stack.Observer == nil || stack.Registry == nil || stack.MeterProvider == nil {
		t.Fatalf("incomplete stack: %+v", stack)
	}

	ctx, span := stack.Tracer.Start(context.Background(), "stack-span")
	span.End()
	stack.Logger.InfoContext(ctx, "correlated", "key", "value")
	if !strings.Contains(buf.String(), `"msg":"correlated"`) {
		t.Fatalf("stdout log = %q", buf.String())
	}

	req := httptest.NewRequest(http.MethodGet, "http://example.test/stack", nil)
	lifecycle, ok := stack.Observer.(zhmetrics.RequestLifecycleObserver)
	if !ok {
		t.Fatalf("observer %T does not implement RequestLifecycleObserver", stack.Observer)
	}
	session := lifecycle.StartRequest(ctx, req)
	if session == nil {
		t.Fatal("StartRequest returned nil session")
	}
	session.End(ctx, zhmetrics.RequestObservation{
		Request:      req,
		RoutePattern: "/stack",
		StatusCode:   http.StatusOK,
		StartTime:    time.Now().Add(-time.Millisecond),
		Duration:     time.Millisecond,
		ResponseSize: 2,
	})
	stack.Registry.Counter("stack_custom_total").Inc()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := stack.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := stack.Shutdown(context.Background()); err != nil {
		t.Fatalf("repeated Shutdown: %v", err)
	}

	collector.mu.Lock()
	defer collector.mu.Unlock()

	instanceIDs := make(map[string]bool)
	environments := make(map[string]bool)
	spanTraceIDs := make(map[string]bool)
	for _, req := range collector.traces {
		for _, rs := range req.ResourceSpans {
			instanceIDs[resourceAttrValue(rs.Resource.GetAttributes(), "service.instance.id")] = true
			environments[resourceAttrValue(rs.Resource.GetAttributes(), "deployment.environment")] = true
			for _, ss := range rs.ScopeSpans {
				for _, span := range ss.Spans {
					spanTraceIDs[string(span.TraceId)] = true
				}
			}
		}
	}
	if len(spanTraceIDs) == 0 {
		t.Fatal("expected exported trace")
	}

	metricNames := make(map[string]bool)
	for _, req := range collector.metrics {
		for _, rm := range req.ResourceMetrics {
			instanceIDs[resourceAttrValue(rm.Resource.GetAttributes(), "service.instance.id")] = true
			environments[resourceAttrValue(rm.Resource.GetAttributes(), "deployment.environment")] = true
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					metricNames[m.Name] = true
				}
			}
		}
	}
	for _, name := range []string{"http.server.request.duration", "stack_custom_total"} {
		if !metricNames[name] {
			t.Fatalf("exported metrics = %v, want %q", metricNames, name)
		}
	}

	correlatedLog := false
	for _, req := range collector.logs {
		for _, rl := range req.ResourceLogs {
			instanceIDs[resourceAttrValue(rl.Resource.GetAttributes(), "service.instance.id")] = true
			environments[resourceAttrValue(rl.Resource.GetAttributes(), "deployment.environment")] = true
			for _, sl := range rl.ScopeLogs {
				for _, record := range sl.LogRecords {
					if spanTraceIDs[string(record.TraceId)] {
						correlatedLog = true
					}
				}
			}
		}
	}
	if !correlatedLog {
		t.Fatal("expected exported log record correlated with exported trace")
	}
	if len(instanceIDs) != 1 || !instanceIDs["stack-instance"] {
		t.Fatalf("exported service.instance.id values = %v, want only stack-instance", instanceIDs)
	}
	if len(environments) != 1 || !environments["test"] {
		t.Fatalf("exported deployment.environment values = %v, want only test", environments)
	}
}

func TestNewEnabledHTTP(t *testing.T) {
	var mu sync.Mutex
	paths := make(map[string]bool)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths[r.URL.Path] = true
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	stub(t, &lookupHostname, func() (string, error) { return "default-host", nil })

	stack, err := New(context.Background(), Config{
		Enabled:        true,
		ServiceName:    "http-test",
		Protocol:       " HTTP ",
		Endpoint:       strings.TrimPrefix(server.URL, "http://"),
		Insecure:       true,
		ExportInterval: 50 * time.Millisecond,
		LogWriter:      io.Discard,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if stack.Logger == nil || stack.Tracer == nil || stack.Observer == nil || stack.Registry == nil || stack.MeterProvider == nil {
		t.Fatalf("incomplete stack: %+v", stack)
	}

	ctx, span := stack.Tracer.Start(context.Background(), "http-span")
	span.End()
	stack.Logger.InfoContext(ctx, "http-log")
	stack.Registry.Counter("http_custom_total").Inc()
	stack.Observer.ObserveRequest(ctx, zhmetrics.RequestObservation{
		Request:      httptest.NewRequest(http.MethodGet, "http://example.test/http", nil),
		RoutePattern: "/http",
		StatusCode:   http.StatusOK,
		StartTime:    time.Now().Add(-time.Millisecond),
		Duration:     time.Millisecond,
	})

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := stack.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, path := range []string{"/v1/logs", "/v1/metrics", "/v1/traces"} {
		if !paths[path] {
			t.Fatalf("HTTP export paths = %v, want %s", paths, path)
		}
	}
}

type otlpCollector struct {
	mu      sync.Mutex
	metrics []*metricspb.ExportMetricsServiceRequest
	logs    []*logspb.ExportLogsServiceRequest
	traces  []*tracepb.ExportTraceServiceRequest
}

type otlpMetricsServer struct {
	metricspb.UnimplementedMetricsServiceServer
	collector *otlpCollector
}

func (s *otlpMetricsServer) Export(_ context.Context, req *metricspb.ExportMetricsServiceRequest) (*metricspb.ExportMetricsServiceResponse, error) {
	s.collector.mu.Lock()
	s.collector.metrics = append(s.collector.metrics, req)
	s.collector.mu.Unlock()
	return &metricspb.ExportMetricsServiceResponse{}, nil
}

type otlpLogsServer struct {
	logspb.UnimplementedLogsServiceServer
	collector *otlpCollector
}

func (s *otlpLogsServer) Export(_ context.Context, req *logspb.ExportLogsServiceRequest) (*logspb.ExportLogsServiceResponse, error) {
	s.collector.mu.Lock()
	s.collector.logs = append(s.collector.logs, req)
	s.collector.mu.Unlock()
	return &logspb.ExportLogsServiceResponse{}, nil
}

type otlpTracesServer struct {
	tracepb.UnimplementedTraceServiceServer
	collector *otlpCollector
}

func (s *otlpTracesServer) Export(_ context.Context, req *tracepb.ExportTraceServiceRequest) (*tracepb.ExportTraceServiceResponse, error) {
	s.collector.mu.Lock()
	s.collector.traces = append(s.collector.traces, req)
	s.collector.mu.Unlock()
	return &tracepb.ExportTraceServiceResponse{}, nil
}

func startOTLPCollector(t *testing.T) (string, *otlpCollector) {
	t.Helper()
	var lc net.ListenConfig
	lis, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	collector := &otlpCollector{}
	srv := grpc.NewServer()
	metricspb.RegisterMetricsServiceServer(srv, &otlpMetricsServer{collector: collector})
	logspb.RegisterLogsServiceServer(srv, &otlpLogsServer{collector: collector})
	tracepb.RegisterTraceServiceServer(srv, &otlpTracesServer{collector: collector})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String(), collector
}

func resourceAttrValue(attrs []*commonpb.KeyValue, key string) string {
	for _, attr := range attrs {
		if attr.Key == key {
			return attr.Value.GetStringValue()
		}
	}
	return ""
}

func attrValue(attrs []attribute.KeyValue, key string) string {
	for _, attr := range attrs {
		if string(attr.Key) == key {
			return attr.Value.AsString()
		}
	}
	return ""
}
