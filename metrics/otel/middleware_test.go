package metrics

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
)

func TestNewMiddlewareRecordsRouteAndStatus(t *testing.T) {
	reader, mp := newReaderProvider(t)
	mw, err := NewMiddleware(MiddlewareConfig{
		Config: Config{MeterProvider: mp, RecordActiveRequests: true},
		RoutePattern: func(r *http.Request) (string, bool) {
			if r.URL.Path == "/users/42" {
				return "/users/{id}", true
			}
			return "", false
		},
	})
	if err != nil {
		t.Fatalf("NewMiddleware: %v", err)
	}
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("ok"))
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/users/42", nil))
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d", rec.Code)
	}
	metrics := collectMetrics(t, reader)
	dp := metrics["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if got := attributeString(t, dp.Attributes, "http.route"); got != "/users/{id}" {
		t.Fatalf("route = %q", got)
	}
	if got := attributeInt(t, dp.Attributes, "http.response.status_code"); got != 201 {
		t.Fatalf("status attr = %d", got)
	}
	active := metrics["http.server.active_requests"].Data.(metricdata.Sum[int64])
	if len(active.DataPoints) != 1 || active.DataPoints[0].Value != 0 {
		t.Fatalf("active requests = %+v", active.DataPoints)
	}
}

func TestNewMiddlewareRoutePatternFallback(t *testing.T) {
	cases := []struct {
		pattern string
		want    string
	}{
		{"GET /users/{id}", "/users/{id}"},
		{"/{$}", "/"},
		{"/", ""},
		{"", ""},
		{"/static", "/static"},
	}
	for _, tc := range cases {
		t.Run(tc.pattern, func(t *testing.T) {
			reader, mp := newReaderProvider(t)
			mw, err := NewMiddleware(MiddlewareConfig{Config: Config{MeterProvider: mp}})
			if err != nil {
				t.Fatalf("NewMiddleware: %v", err)
			}
			req := httptest.NewRequest(http.MethodGet, "/whatever", nil)
			req.Pattern = tc.pattern
			mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).
				ServeHTTP(httptest.NewRecorder(), req)
			dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
			if tc.want == "" {
				if hasAttribute(dp.Attributes, "http.route") {
					t.Fatalf("http.route should be omitted: %v", dp.Attributes.ToSlice())
				}
			} else if got := attributeString(t, dp.Attributes, "http.route"); got != tc.want {
				t.Fatalf("http.route = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestNewMiddlewareFilters(t *testing.T) {
	reader, mp := newReaderProvider(t)
	mw, err := NewMiddleware(MiddlewareConfig{
		Config:        Config{MeterProvider: mp},
		ExcludedPaths: []string{"/health", "/metrics/*"},
	})
	if err != nil {
		t.Fatalf("NewMiddleware: %v", err)
	}
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	for _, path := range []string{"/health", "/metrics/x"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	if got := collectMetrics(t, reader); len(got) != 0 {
		t.Fatalf("excluded paths recorded metrics: %v", got)
	}
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/ok", nil))
	if got := collectMetrics(t, reader); len(got) != 1 {
		t.Fatalf("expected duration metric, got %v", got)
	}

	reader2, mp2 := newReaderProvider(t)
	included, err := NewMiddleware(MiddlewareConfig{
		Config:        Config{MeterProvider: mp2},
		IncludedPaths: []string{"/api/"},
	})
	if err != nil {
		t.Fatalf("NewMiddleware included: %v", err)
	}
	ih := included(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	ih.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/other", nil))
	if got := collectMetrics(t, reader2); len(got) != 0 {
		t.Fatalf("non-included path recorded metrics: %v", got)
	}
	ih.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/x", nil))
	if got := collectMetrics(t, reader2); len(got) != 1 {
		t.Fatalf("included path not recorded: %v", got)
	}
}

func TestNewMiddlewareBothPathListsPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	_, _ = NewMiddleware(MiddlewareConfig{
		ExcludedPaths: []string{"/a"},
		IncludedPaths: []string{"/b"},
	})
}

func TestNewMiddlewarePanicBeforeWrite(t *testing.T) {
	reader, mp := newReaderProvider(t)
	mw, err := NewMiddleware(MiddlewareConfig{Config: Config{MeterProvider: mp}})
	if err != nil {
		t.Fatalf("NewMiddleware: %v", err)
	}
	h := mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))
	func() {
		defer func() {
			if rvr := recover(); rvr != "boom" {
				t.Fatalf("panic = %v", rvr)
			}
		}()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if got := attributeInt(t, dp.Attributes, "http.response.status_code"); got != 500 {
		t.Fatalf("status attr = %d, want 500", got)
	}
	if got := attributeString(t, dp.Attributes, "error.type"); got != "500" {
		t.Fatalf("error.type = %q", got)
	}
}

func TestNewMiddlewarePanicAfterCommit(t *testing.T) {
	reader, mp := newReaderProvider(t)
	mw, err := NewMiddleware(MiddlewareConfig{Config: Config{MeterProvider: mp}})
	if err != nil {
		t.Fatalf("NewMiddleware: %v", err)
	}
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("partial"))
		panic("late")
	}))
	func() {
		defer func() {
			if rvr := recover(); rvr != "late" {
				t.Fatalf("panic = %v", rvr)
			}
		}()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if got := attributeInt(t, dp.Attributes, "http.response.status_code"); got != 201 {
		t.Fatalf("status attr = %d, want 201", got)
	}
	if got := attributeString(t, dp.Attributes, "error.type"); got != "string" {
		t.Fatalf("error.type = %q, want string", got)
	}
}

func TestNewMiddlewareObserverCallbackPanicIsolated(t *testing.T) {
	// CustomAttributes panics, but the request still completes and duration records.
	reader, mp := newReaderProvider(t)
	mw, err := NewMiddleware(MiddlewareConfig{Config: Config{
		MeterProvider: mp,
		CustomAttributes: func(*http.Request, zhmetrics.RequestObservation) []attribute.KeyValue {
			panic("custom panic")
		},
	}})
	if err != nil {
		t.Fatalf("NewMiddleware: %v", err)
	}
	rec := httptest.NewRecorder()
	mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusTeapot {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := collectMetrics(t, reader); len(got) != 1 {
		t.Fatalf("metrics = %v", got)
	}
}

func TestNewMiddlewarePathFilterTrailingSlashParity(t *testing.T) {
	t.Run("excluded trailing slash covers base path", func(t *testing.T) {
		reader, mp := newReaderProvider(t)
		mw, err := NewMiddleware(MiddlewareConfig{
			Config:        Config{MeterProvider: mp},
			ExcludedPaths: []string{"/health/"},
		})
		if err != nil {
			t.Fatalf("NewMiddleware: %v", err)
		}
		h := mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		for _, path := range []string{"/health", "/health/", "/health/x"} {
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
		}
		if got := collectMetrics(t, reader); len(got) != 0 {
			t.Fatalf("excluded trailing slash paths recorded metrics: %v", got)
		}
		// Escaped slashes are excluded by escaped path matching only.
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/health%2Fsecret", nil))
		if got := collectMetrics(t, reader); len(got) != 1 {
			t.Fatalf("escaped path should not be excluded: %v", got)
		}
	})

	t.Run("included trailing slash covers base and versioned paths", func(t *testing.T) {
		reader, mp := newReaderProvider(t)
		mw, err := NewMiddleware(MiddlewareConfig{
			Config:        Config{MeterProvider: mp},
			IncludedPaths: []string{"/api/"},
		})
		if err != nil {
			t.Fatalf("NewMiddleware: %v", err)
		}
		h := mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		for _, path := range []string{"/api", "/api/", "/api/x", "/v2/api/x"} {
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
		}
		for _, path := range []string{"/other", "/apix", "/v2/other"} {
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
		}
		dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
		if dp.Count != 4 {
			t.Fatalf("included request count = %d, want 4", dp.Count)
		}
	})
}

func TestNewMiddlewareRoutePatternPanicIsolated(t *testing.T) {
	reader, mp := newReaderProvider(t)
	mw, err := NewMiddleware(MiddlewareConfig{
		Config: Config{MeterProvider: mp},
		RoutePattern: func(*http.Request) (string, bool) {
			panic("route panic")
		},
	})
	if err != nil {
		t.Fatalf("NewMiddleware: %v", err)
	}
	rec := httptest.NewRecorder()
	mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/x", nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d", rec.Code)
	}
	dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if got := attributeInt(t, dp.Attributes, "http.response.status_code"); got != 202 {
		t.Fatalf("status attr = %d", got)
	}
	if hasAttribute(dp.Attributes, "http.route") {
		t.Fatalf("route attr should be omitted after panic: %v", dp.Attributes.ToSlice())
	}
}

func TestNewMiddlewareRequestSnapshot(t *testing.T) {
	reader, mp := newReaderProvider(t)
	mw, err := NewMiddleware(MiddlewareConfig{Config: Config{
		MeterProvider: mp,
		CustomAttributes: func(r *http.Request, _ zhmetrics.RequestObservation) []attribute.KeyValue {
			return []attribute.KeyValue{attribute.String("observed.path", r.URL.Path)}
		},
	}})
	if err != nil {
		t.Fatalf("NewMiddleware: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/original", nil)
	mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = "/mutated"
		r.Header.Set("X-Mutated", "1")
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(httptest.NewRecorder(), req)
	dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if got := attributeString(t, dp.Attributes, "observed.path"); got != "/original" {
		t.Fatalf("observed.path = %q, want original snapshot", got)
	}
}
