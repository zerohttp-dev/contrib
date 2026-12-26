package metrics

import (
	"bytes"
	"context"
	"crypto/tls"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	otelTrace "go.opentelemetry.io/otel/trace"
	zlog "go.zerohttp.dev/zerohttp/v2/log"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
	zhtrace "go.zerohttp.dev/zerohttp/v2/trace"
)

var semconvDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

func newReaderProvider(t *testing.T) (*metric.ManualReader, *metric.MeterProvider) {
	t.Helper()
	reader := metric.NewManualReader()
	mp := metric.NewMeterProvider(metric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	return reader, mp
}

func collectMetrics(t *testing.T, reader *metric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	out := make(map[string]metricdata.Metrics)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

func attributeString(t *testing.T, set attribute.Set, key string) string {
	t.Helper()
	v, ok := set.Value(attribute.Key(key))
	if !ok {
		t.Fatalf("attribute %q missing in %v", key, set.ToSlice())
	}
	return v.AsString()
}

func attributeInt(t *testing.T, set attribute.Set, key string) int64 {
	t.Helper()
	v, ok := set.Value(attribute.Key(key))
	if !ok {
		t.Fatalf("attribute %q missing in %v", key, set.ToSlice())
	}
	return v.AsInt64()
}

func hasAttribute(set attribute.Set, key string) bool {
	return set.HasValue(attribute.Key(key))
}

func TestObserverRecordsSemconvMetrics(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{
		MeterProvider:        mp,
		ServerAddress:        "api.example.com",
		ServerPort:           8443,
		RecordBodySize:       true,
		RecordActiveRequests: true,
	})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/users/42?x=1", nil)
	req.Proto = "HTTP/1.1"
	req.TLS = &tls.ConnectionState{}
	obs.ObserveRequest(context.Background(), zhmetrics.RequestObservation{
		Request:      req,
		RoutePattern: "/users/{id}",
		StatusCode:   http.StatusCreated,
		StartTime:    time.Now().Add(-250 * time.Millisecond),
		Duration:     250 * time.Millisecond,
		RequestSize:  100,
		ResponseSize: 50,
	})

	metrics := collectMetrics(t, reader)
	if len(metrics) != 3 {
		t.Fatalf("collected metrics = %v", metrics)
	}

	duration := metrics["http.server.request.duration"]
	if duration.Unit != "s" {
		t.Fatalf("duration unit = %q", duration.Unit)
	}
	durHist, ok := duration.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("duration data type = %T", duration.Data)
	}
	if len(durHist.DataPoints) != 1 {
		t.Fatalf("duration points = %d", len(durHist.DataPoints))
	}
	dp := durHist.DataPoints[0]
	if !slices.Equal(dp.Bounds, semconvDurationBuckets) {
		t.Fatalf("duration bounds = %v", dp.Bounds)
	}
	if dp.Count != 1 || dp.Sum != 0.25 {
		t.Fatalf("duration count/sum = %d/%v", dp.Count, dp.Sum)
	}
	if got := attributeString(t, dp.Attributes, "http.request.method"); got != "POST" {
		t.Fatalf("method = %q", got)
	}
	if got := attributeString(t, dp.Attributes, "url.scheme"); got != "https" {
		t.Fatalf("scheme = %q", got)
	}
	if got := attributeString(t, dp.Attributes, "http.route"); got != "/users/{id}" {
		t.Fatalf("route = %q", got)
	}
	if got := attributeString(t, dp.Attributes, "network.protocol.version"); got != "1.1" {
		t.Fatalf("protocol version = %q", got)
	}
	if got := attributeInt(t, dp.Attributes, "http.response.status_code"); got != 201 {
		t.Fatalf("status = %d", got)
	}
	if got := attributeString(t, dp.Attributes, "server.address"); got != "api.example.com" {
		t.Fatalf("server.address = %q", got)
	}
	if got := attributeInt(t, dp.Attributes, "server.port"); got != 8443 {
		t.Fatalf("server.port = %d", got)
	}
	if hasAttribute(dp.Attributes, "error.type") {
		t.Fatalf("unexpected error.type: %v", dp.Attributes.ToSlice())
	}

	reqSize, ok := metrics["http.server.request.body.size"].Data.(metricdata.Histogram[int64])
	if !ok {
		t.Fatalf("request body size data type = %T", metrics["http.server.request.body.size"].Data)
	}
	if metrics["http.server.request.body.size"].Unit != "By" {
		t.Fatalf("request body size unit = %q", metrics["http.server.request.body.size"].Unit)
	}
	if len(reqSize.DataPoints) != 1 || reqSize.DataPoints[0].Sum != 100 || reqSize.DataPoints[0].Count != 1 {
		t.Fatalf("request body size points = %+v", reqSize.DataPoints)
	}
	if got := attributeString(t, reqSize.DataPoints[0].Attributes, "http.request.method"); got != "POST" {
		t.Fatalf("request size method = %q", got)
	}

	respSize, ok := metrics["http.server.response.body.size"].Data.(metricdata.Histogram[int64])
	if !ok {
		t.Fatalf("response body size data type = %T", metrics["http.server.response.body.size"].Data)
	}
	if len(respSize.DataPoints) != 1 || respSize.DataPoints[0].Sum != 50 || respSize.DataPoints[0].Count != 1 {
		t.Fatalf("response body size points = %+v", respSize.DataPoints)
	}
}

func TestObserverCustomDurationBuckets(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{MeterProvider: mp, DurationBuckets: []float64{0.1, 0.5}})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	obs.ObserveRequest(context.Background(), zhmetrics.RequestObservation{
		Request: httptest.NewRequest(http.MethodGet, "/", nil), StatusCode: 200, Duration: time.Millisecond,
	})
	m := collectMetrics(t, reader)["http.server.request.duration"]
	dp := m.Data.(metricdata.Histogram[float64]).DataPoints[0]
	if !slices.Equal(dp.Bounds, []float64{0.1, 0.5}) {
		t.Fatalf("bounds = %v", dp.Bounds)
	}
}

func TestObserverBodySizeUnknownAndOptionalMetrics(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{MeterProvider: mp})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	if _, ok := obs.(zhmetrics.RequestLifecycleObserver); ok {
		t.Fatal("observer without RecordActiveRequests must not implement lifecycle")
	}
	obs.ObserveRequest(context.Background(), zhmetrics.RequestObservation{
		Request:      httptest.NewRequest(http.MethodGet, "/", nil),
		StatusCode:   200,
		RequestSize:  -1,
		ResponseSize: 10,
	})
	metrics := collectMetrics(t, reader)
	if len(metrics) != 1 {
		t.Fatalf("only duration expected, got %v", metrics)
	}
}

func TestObserverBodySizeUnknownWhenEnabled(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{MeterProvider: mp, RecordBodySize: true})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	obs.ObserveRequest(context.Background(), zhmetrics.RequestObservation{
		Request:      httptest.NewRequest(http.MethodGet, "/", nil),
		StatusCode:   200,
		RequestSize:  -1,
		ResponseSize: 0,
	})
	metrics := collectMetrics(t, reader)
	if _, ok := metrics["http.server.request.body.size"]; ok {
		t.Fatal("unknown request size should be omitted")
	}
	resp := metrics["http.server.response.body.size"].Data.(metricdata.Histogram[int64])
	if len(resp.DataPoints) != 1 || resp.DataPoints[0].Sum != 0 {
		t.Fatalf("zero response size should be recorded: %+v", resp.DataPoints)
	}
}

func TestObserverNilRequest(t *testing.T) {
	_, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{MeterProvider: mp, RecordActiveRequests: true})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	obs.ObserveRequest(context.Background(), zhmetrics.RequestObservation{})
	lco := obs.(zhmetrics.RequestLifecycleObserver)
	if sess := lco.StartRequest(context.Background(), nil); sess != nil {
		t.Fatalf("nil request session = %v", sess)
	}
}

func TestObserverScheme(t *testing.T) {
	cases := []struct {
		name     string
		build    func() *http.Request
		trust    bool
		expected string
	}{
		{
			name: "http default",
			build: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "/", nil)
			},
			expected: "http",
		},
		{
			name: "tls",
			build: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/", nil)
				r.TLS = &tls.ConnectionState{}
				return r
			},
			expected: "https",
		},
		{
			name: "forwarded untrusted",
			build: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/", nil)
				r.Header.Set("X-Forwarded-Proto", "https")
				return r
			},
			expected: "http",
		},
		{
			name: "forwarded trusted",
			build: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/", nil)
				r.Header.Set("X-Forwarded-Proto", "https, http")
				return r
			},
			trust:    true,
			expected: "https",
		},
		{
			name: "forwarded invalid",
			build: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/", nil)
				r.Header.Set("X-Forwarded-Proto", "ftp")
				return r
			},
			trust:    true,
			expected: "http",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader, mp := newReaderProvider(t)
			obs, err := NewObserver(Config{MeterProvider: mp, TrustForwardedProto: tc.trust})
			if err != nil {
				t.Fatalf("NewObserver: %v", err)
			}
			obs.ObserveRequest(context.Background(), zhmetrics.RequestObservation{
				Request: tc.build(), StatusCode: 200,
			})
			dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
			if got := attributeString(t, dp.Attributes, "url.scheme"); got != tc.expected {
				t.Fatalf("scheme = %q, want %q", got, tc.expected)
			}
		})
	}
}

func TestObserverRouteAndErrorType(t *testing.T) {
	type boom struct{}
	cases := []struct {
		name      string
		obs       zhmetrics.RequestObservation
		wantRoute string
		wantError string
	}{
		{
			name:      "unmatched route omitted",
			obs:       zhmetrics.RequestObservation{StatusCode: 404},
			wantError: "404",
		},
		{
			name:      "matched route included",
			obs:       zhmetrics.RequestObservation{RoutePattern: "/x", StatusCode: 200},
			wantRoute: "/x",
		},
		{
			name:      "server error",
			obs:       zhmetrics.RequestObservation{StatusCode: 503},
			wantError: "503",
		},
		{
			name:      "panic committed success uses type",
			obs:       zhmetrics.RequestObservation{StatusCode: 200, Panicked: true, PanicValue: boom{}},
			wantError: "metrics.boom",
		},
		{
			name:      "panic nil value",
			obs:       zhmetrics.RequestObservation{StatusCode: 200, Panicked: true},
			wantError: "panic",
		},
		{
			name:      "panic status 500 prefers status",
			obs:       zhmetrics.RequestObservation{StatusCode: 500, Panicked: true, PanicValue: boom{}},
			wantError: "500",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader, mp := newReaderProvider(t)
			obs, err := NewObserver(Config{MeterProvider: mp})
			if err != nil {
				t.Fatalf("NewObserver: %v", err)
			}
			tc.obs.Request = httptest.NewRequest(http.MethodGet, "/x", nil)
			obs.ObserveRequest(context.Background(), tc.obs)
			dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
			if tc.wantRoute == "" {
				if hasAttribute(dp.Attributes, "http.route") {
					t.Fatalf("http.route should be omitted: %v", dp.Attributes.ToSlice())
				}
			} else if got := attributeString(t, dp.Attributes, "http.route"); got != tc.wantRoute {
				t.Fatalf("http.route = %q, want %q", got, tc.wantRoute)
			}
			if tc.wantError == "" {
				if hasAttribute(dp.Attributes, "error.type") {
					t.Fatalf("error.type should be omitted: %v", dp.Attributes.ToSlice())
				}
			} else if got := attributeString(t, dp.Attributes, "error.type"); got != tc.wantError {
				t.Fatalf("error.type = %q, want %q", got, tc.wantError)
			}
		})
	}
}

func TestObserverCustomAttributesPrecedence(t *testing.T) {
	reader, mp := newReaderProvider(t)
	calls := 0
	obs, err := NewObserver(Config{
		MeterProvider:  mp,
		RecordBodySize: true,
		CustomAttributes: func(*http.Request, zhmetrics.RequestObservation) []attribute.KeyValue {
			calls++
			return []attribute.KeyValue{
				attribute.String("error.type", "custom"),
				attribute.String("http.route", "/override"),
				attribute.String("http.request.method", "PUT"),
				attribute.String("url.scheme", "https"),
				attribute.String("tenant", "acme"),
			}
		},
	})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	obs.ObserveRequest(context.Background(), zhmetrics.RequestObservation{
		Request:      httptest.NewRequest(http.MethodGet, "/orig", nil),
		RoutePattern: "/orig",
		StatusCode:   500,
		RequestSize:  5,
		ResponseSize: 6,
	})
	if calls != 1 {
		t.Fatalf("CustomAttributes calls = %d, want 1", calls)
	}
	metrics := collectMetrics(t, reader)
	dp := metrics["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if got := attributeString(t, dp.Attributes, "error.type"); got != "custom" {
		t.Fatalf("error.type = %q", got)
	}
	if got := attributeString(t, dp.Attributes, "http.route"); got != "/override" {
		t.Fatalf("http.route = %q", got)
	}
	if got := attributeString(t, dp.Attributes, "tenant"); got != "acme" {
		t.Fatalf("tenant = %q", got)
	}
	if got := attributeString(t, dp.Attributes, "http.request.method"); got != "GET" {
		t.Fatalf("method should remain fixed, got %q", got)
	}
	if got := attributeString(t, dp.Attributes, "url.scheme"); got != "http" {
		t.Fatalf("scheme should remain fixed, got %q", got)
	}
	reqSize := metrics["http.server.request.body.size"].Data.(metricdata.Histogram[int64]).DataPoints[0]
	if got := attributeString(t, reqSize.Attributes, "tenant"); got != "acme" {
		t.Fatalf("body size tenant = %q", got)
	}
}

func TestObserverCustomAttributesPanicIsolated(t *testing.T) {
	reader, mp := newReaderProvider(t)
	var buf bytes.Buffer
	obs, err := NewObserver(Config{
		MeterProvider: mp,
		CustomAttributes: func(*http.Request, zhmetrics.RequestObservation) []attribute.KeyValue {
			panic("bad attributes")
		},
	})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	ctx := zlog.WithLogger(req.Context(), slog.New(slog.NewJSONHandler(&buf, nil)))
	obs.ObserveRequest(ctx, zhmetrics.RequestObservation{Request: req.WithContext(ctx), StatusCode: 200})
	if !bytes.Contains(buf.Bytes(), []byte("CustomAttributes panicked")) {
		t.Fatalf("panic log missing: %s", buf.String())
	}
	dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if hasAttribute(dp.Attributes, "tenant") {
		t.Fatal("custom attrs should be discarded on panic")
	}
}

func TestObserverActiveRequestsSession(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{MeterProvider: mp, RecordActiveRequests: true})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	lco, ok := obs.(zhmetrics.RequestLifecycleObserver)
	if !ok {
		t.Fatal("observer should implement RequestLifecycleObserver")
	}
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	ctx := context.Background()
	sess := lco.StartRequest(ctx, req)
	if sess == nil {
		t.Fatal("session is nil")
	}
	// Mutate the request after start; End must use the attributes captured at start.
	req.Method = http.MethodPost
	req.TLS = &tls.ConnectionState{}
	req.Header.Set("X-Forwarded-Proto", "https")
	sess.End(ctx, zhmetrics.RequestObservation{Request: req, StatusCode: 200})

	metrics := collectMetrics(t, reader)
	active := metrics["http.server.active_requests"].Data.(metricdata.Sum[int64])
	if len(active.DataPoints) != 1 {
		t.Fatalf("active data points = %d: %+v", len(active.DataPoints), active.DataPoints)
	}
	dp := active.DataPoints[0]
	if dp.Value != 0 {
		t.Fatalf("active requests = %d, want 0", dp.Value)
	}
	if got := attributeString(t, dp.Attributes, "http.request.method"); got != "GET" {
		t.Fatalf("active method = %q, want GET", got)
	}
	if got := attributeString(t, dp.Attributes, "url.scheme"); got != "http" {
		t.Fatalf("active scheme = %q, want http", got)
	}
}

func TestObserverMethodNormalizationAndProtocolVersion(t *testing.T) {
	methods := map[string]string{
		http.MethodGet:  "GET",
		http.MethodPost: "POST",
		"QUERY":         "QUERY",
		"PURGE":         "_OTHER",
		"":              "_OTHER",
		"get":           "_OTHER",
	}
	for input, want := range methods {
		if got := string(normalizeMethod(input)); got != want {
			t.Errorf("normalizeMethod(%q) = %q, want %q", input, got, want)
		}
	}
	versions := map[string]string{
		"HTTP/1.1": "1.1",
		"HTTP/2.0": "2",
		"HTTP/2":   "2",
		"HTTP/3.0": "3",
		"HTTP/3":   "3",
		"HTTP/1.0": "",
		"HTTP/0.9": "",
		"HTTP/4":   "",
		"SPDY/3":   "",
		"":         "",
	}
	for input, want := range versions {
		if got := protocolVersion(input); got != want {
			t.Errorf("protocolVersion(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestObserverExemplarNativeOTelSpan(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{MeterProvider: mp})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	traceID, _ := otelTrace.TraceIDFromHex("0123456789abcdef0123456789abcdef")
	spanID, _ := otelTrace.SpanIDFromHex("0123456789abcdef")
	sc := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: otelTrace.FlagsSampled,
	})
	ctx := otelTrace.ContextWithSpanContext(context.Background(), sc)
	obs.ObserveRequest(ctx, zhmetrics.RequestObservation{
		Request: httptest.NewRequest(http.MethodGet, "/", nil), StatusCode: 200, Duration: time.Millisecond,
	})
	dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if len(dp.Exemplars) == 0 {
		t.Fatal("no exemplar recorded")
	}
	ex := dp.Exemplars[0]
	if !bytes.Equal(ex.TraceID, traceID[:]) || !bytes.Equal(ex.SpanID, spanID[:]) {
		t.Fatalf("exemplar trace=%x span=%x", ex.TraceID, ex.SpanID)
	}
}

type providerSpan struct {
	zhtrace.Span
	tc zhtrace.TraceContext
}

func (s providerSpan) SpanContext() zhtrace.TraceContext { return s.tc }

func TestObserverExemplarZerohttpTraceFallback(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{MeterProvider: mp})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	tc := zhtrace.TraceContext{
		TraceID: "0123456789abcdef0123456789abcdef",
		SpanID:  "0123456789abcdef",
		Flags:   1,
	}
	ctx := zhtrace.ContextWithSpanContext(context.Background(), tc)
	obs.ObserveRequest(ctx, zhmetrics.RequestObservation{
		Request: httptest.NewRequest(http.MethodGet, "/", nil), StatusCode: 200, Duration: time.Millisecond,
	})
	dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if len(dp.Exemplars) == 0 {
		t.Fatal("no exemplar recorded")
	}
	wantTraceID, _ := otelTrace.TraceIDFromHex(tc.TraceID)
	wantSpanID, _ := otelTrace.SpanIDFromHex(tc.SpanID)
	ex := dp.Exemplars[0]
	if !bytes.Equal(ex.TraceID, wantTraceID[:]) || !bytes.Equal(ex.SpanID, wantSpanID[:]) {
		t.Fatalf("exemplar trace=%x span=%x", ex.TraceID, ex.SpanID)
	}
}

func TestObserverExemplarUsesActiveNestedSpan(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{MeterProvider: mp})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	outer := zhtrace.TraceContext{
		TraceID: "0123456789abcdef0123456789abcdef",
		SpanID:  "1111111111111111",
		Flags:   1,
	}
	inner := outer
	inner.SpanID = "2222222222222222"
	_, noopSpan := zhtrace.NewNoopTracer().Start(context.Background(), "inner")
	ctx := zhtrace.ContextWithSpanContext(context.Background(), outer)
	ctx = zhtrace.ContextWithSpan(ctx, providerSpan{Span: noopSpan, tc: inner})
	obs.ObserveRequest(ctx, zhmetrics.RequestObservation{
		Request: httptest.NewRequest(http.MethodGet, "/", nil), StatusCode: 200, Duration: time.Millisecond,
	})
	dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if len(dp.Exemplars) == 0 {
		t.Fatal("no exemplar recorded")
	}
	wantSpanID, _ := otelTrace.SpanIDFromHex(inner.SpanID)
	if !bytes.Equal(dp.Exemplars[0].SpanID, wantSpanID[:]) {
		t.Fatalf("exemplar span = %x, want %x", dp.Exemplars[0].SpanID, wantSpanID)
	}
}

func TestObserverActiveRequestsZerohttpExemplarFallback(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{MeterProvider: mp, RecordActiveRequests: true})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	lco, ok := obs.(zhmetrics.RequestLifecycleObserver)
	if !ok {
		t.Fatal("observer should implement RequestLifecycleObserver")
	}
	tc := zhtrace.TraceContext{
		TraceID: "0123456789abcdef0123456789abcdef",
		SpanID:  "0123456789abcdef",
		Flags:   1,
	}
	ctx := zhtrace.ContextWithSpanContext(context.Background(), tc)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	sess := lco.StartRequest(ctx, req)
	if sess == nil {
		t.Fatal("session is nil")
	}
	sess.End(ctx, zhmetrics.RequestObservation{Request: req, StatusCode: 200, Duration: time.Millisecond})

	wantTraceID, _ := otelTrace.TraceIDFromHex(tc.TraceID)
	wantSpanID, _ := otelTrace.SpanIDFromHex(tc.SpanID)
	metrics := collectMetrics(t, reader)
	for _, name := range []string{"http.server.active_requests", "http.server.request.duration"} {
		found := false
		switch data := metrics[name].Data.(type) {
		case metricdata.Sum[int64]:
			for _, dp := range data.DataPoints {
				for _, ex := range dp.Exemplars {
					if bytes.Equal(ex.TraceID, wantTraceID[:]) && bytes.Equal(ex.SpanID, wantSpanID[:]) {
						found = true
					}
				}
			}
		case metricdata.Histogram[float64]:
			for _, dp := range data.DataPoints {
				for _, ex := range dp.Exemplars {
					if bytes.Equal(ex.TraceID, wantTraceID[:]) && bytes.Equal(ex.SpanID, wantSpanID[:]) {
						found = true
					}
				}
			}
		}
		if !found {
			t.Errorf("%s missing zerohttp exemplar fallback", name)
		}
	}
}
