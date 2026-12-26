package metrics

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
	zhtrace "go.zerohttp.dev/zerohttp/v2/trace"
)

func TestNewObserverErrorBranches(t *testing.T) {
	t.Run("duration instrument", func(t *testing.T) {
		mp := failMeterProvider{meter: failingMeter{Meter: noop.NewMeterProvider().Meter("noop"), failFloatHist: true}}
		if _, err := NewObserver(Config{MeterProvider: mp}); err == nil {
			t.Fatal("expected duration error")
		}
	})

	noopMeter := noop.NewMeterProvider().Meter("noop")
	t.Run("request body size instrument", func(t *testing.T) {
		mp := failMeterProvider{meter: failingMeter{Meter: noopMeter, failInt64Name: "http.server.request.body.size"}}
		if _, err := NewObserver(Config{MeterProvider: mp, RecordBodySize: true}); err == nil {
			t.Fatal("expected request body error")
		}
	})
	t.Run("response body size instrument", func(t *testing.T) {
		mp := failMeterProvider{meter: failingMeter{Meter: noopMeter, failInt64Name: "http.server.response.body.size"}}
		if _, err := NewObserver(Config{MeterProvider: mp, RecordBodySize: true}); err == nil {
			t.Fatal("expected response body error")
		}
	})
	t.Run("active requests instrument", func(t *testing.T) {
		mp := failMeterProvider{meter: failingMeter{Meter: noopMeter, failUpDown: true}}
		if _, err := NewObserver(Config{MeterProvider: mp, RecordActiveRequests: true}); err == nil {
			t.Fatal("expected active requests error")
		}
	})
	t.Run("global provider and version", func(t *testing.T) {
		obs, err := NewObserver(Config{InstrumentationVersion: "v1.2.3"})
		if err != nil || obs == nil {
			t.Fatalf("NewObserver = %v, %v", obs, err)
		}
	})
}

type failMeterProvider struct {
	metric.MeterProvider
	meter metric.Meter
}

func (p failMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter { return p.meter }

type failingMeter struct {
	metric.Meter
	failFloatHist bool
	failInt64Name string
	failUpDown    bool
}

func (m failingMeter) Float64Histogram(name string, opts ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	if m.failFloatHist {
		return nil, errors.New("float histogram failed")
	}
	return m.Meter.Float64Histogram(name, opts...)
}

func (m failingMeter) Int64Histogram(name string, opts ...metric.Int64HistogramOption) (metric.Int64Histogram, error) {
	if name == m.failInt64Name {
		return nil, errors.New("int64 histogram failed")
	}
	return m.Meter.Int64Histogram(name, opts...)
}

func (m failingMeter) Int64UpDownCounter(name string, opts ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	if m.failUpDown {
		return nil, errors.New("updown counter failed")
	}
	return m.Meter.Int64UpDownCounter(name, opts...)
}

func TestObserverNilContextAndActiveBranches(t *testing.T) {
	reader, mp := newReaderProvider(t)
	obs, err := NewObserver(Config{
		MeterProvider:        mp,
		ServerAddress:        "api.example.com",
		ServerPort:           8443,
		RecordActiveRequests: true,
	})
	if err != nil {
		t.Fatalf("NewObserver: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	var nilCtx context.Context
	obs.ObserveRequest(nilCtx, zhmetrics.RequestObservation{Request: req, StatusCode: 200})

	lco := obs.(zhmetrics.RequestLifecycleObserver)
	sess := lco.StartRequest(nilCtx, req)
	if sess == nil {
		t.Fatal("nil session")
	}
	sess.End(nilCtx, zhmetrics.RequestObservation{})

	metrics := collectMetrics(t, reader)
	active := metrics["http.server.active_requests"].Data.(metricdata.Sum[int64])
	if len(active.DataPoints) != 1 {
		t.Fatalf("active datapoints = %d", len(active.DataPoints))
	}
	if got := attributeString(t, active.DataPoints[0].Attributes, "server.address"); got != "api.example.com" {
		t.Fatalf("active server.address = %q", got)
	}
	if got := attributeInt(t, active.DataPoints[0].Attributes, "server.port"); got != 8443 {
		t.Fatalf("active server.port = %d", got)
	}
}

func TestObserverNormalizeAllMethods(t *testing.T) {
	methods := map[string]string{
		http.MethodConnect: "CONNECT",
		http.MethodDelete:  "DELETE",
		http.MethodGet:     "GET",
		http.MethodHead:    "HEAD",
		http.MethodOptions: "OPTIONS",
		http.MethodPatch:   "PATCH",
		http.MethodPost:    "POST",
		http.MethodPut:     "PUT",
		http.MethodTrace:   "TRACE",
		"QUERY":            "QUERY",
		"UNKNOWN":          "_OTHER",
	}
	for input, want := range methods {
		if got := string(normalizeMethod(input)); got != want {
			t.Errorf("normalizeMethod(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestObserverSpanContextConversionErrors(t *testing.T) {
	validID := "0123456789abcdef0123456789abcdef"
	validSpan := "0123456789abcdef"
	if sc := spanContextFromTraceContext(zhtrace.TraceContext{TraceID: "bad", SpanID: validSpan}); sc.IsValid() {
		t.Fatalf("invalid trace ID produced %+v", sc)
	}
	if sc := spanContextFromTraceContext(zhtrace.TraceContext{TraceID: validID, SpanID: "bad"}); sc.IsValid() {
		t.Fatalf("invalid span ID produced %+v", sc)
	}

	ctx := context.Background()
	if got := exemplarContext(ctx); got != ctx {
		t.Fatal("background context should be unchanged")
	}
	invalidCore := zhtrace.ContextWithSpanContext(context.Background(), zhtrace.TraceContext{TraceID: "bad"})
	if got := exemplarContext(invalidCore); got != invalidCore {
		t.Fatal("invalid core trace context should be unchanged")
	}
}

type callbackObserver struct {
	start    func(context.Context, *http.Request) zhmetrics.RequestSession
	observe  func(context.Context, zhmetrics.RequestObservation)
	observed int
}

func (o *callbackObserver) ObserveRequest(ctx context.Context, obs zhmetrics.RequestObservation) {
	o.observed++
	if o.observe != nil {
		o.observe(ctx, obs)
	}
}

func (o *callbackObserver) StartRequest(ctx context.Context, r *http.Request) zhmetrics.RequestSession {
	if o.start != nil {
		return o.start(ctx, r)
	}
	return nil
}

type panicSession struct{}

func (*panicSession) End(context.Context, zhmetrics.RequestObservation) { panic("end panic") }

func TestStandaloneMiddlewareCallbackIsolation(t *testing.T) {
	t.Run("start panic falls back to observe", func(t *testing.T) {
		obs := &callbackObserver{start: func(context.Context, *http.Request) zhmetrics.RequestSession {
			panic("start panic")
		}}
		mw := newMiddleware(obs, MiddlewareConfig{})
		rec := httptest.NewRecorder()
		mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })).
			ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK || obs.observed != 1 {
			t.Fatalf("status=%d observed=%d", rec.Code, obs.observed)
		}
	})

	t.Run("observe panic isolated", func(t *testing.T) {
		obs := &callbackObserver{observe: func(context.Context, zhmetrics.RequestObservation) { panic("observe panic") }}
		mw := newMiddleware(obs, MiddlewareConfig{})
		rec := httptest.NewRecorder()
		mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusCreated) })).
			ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d", rec.Code)
		}
	})

	t.Run("end panic isolated", func(t *testing.T) {
		obs := &callbackObserver{start: func(context.Context, *http.Request) zhmetrics.RequestSession {
			return &panicSession{}
		}}
		mw := newMiddleware(obs, MiddlewareConfig{})
		rec := httptest.NewRecorder()
		mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })).
			ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusAccepted || obs.observed != 0 {
			t.Fatalf("status=%d observed=%d", rec.Code, obs.observed)
		}
	})

	t.Run("typed nil session falls back", func(t *testing.T) {
		var nilSession *testTypedSession
		obs := &callbackObserver{start: func(context.Context, *http.Request) zhmetrics.RequestSession {
			return nilSession
		}}
		mw := newMiddleware(obs, MiddlewareConfig{})
		rec := httptest.NewRecorder()
		mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })).
			ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK || obs.observed != 1 {
			t.Fatalf("status=%d observed=%d", rec.Code, obs.observed)
		}
	})
}

type testTypedSession struct{}

func (*testTypedSession) End(context.Context, zhmetrics.RequestObservation) {}

func TestStandaloneMiddlewareInvalidBuckets(t *testing.T) {
	_, mp := newReaderProvider(t)
	if _, err := NewMiddleware(MiddlewareConfig{Config: Config{
		MeterProvider:   mp,
		DurationBuckets: []float64{0.5, 0.1},
	}}); err == nil {
		t.Fatal("expected invalid buckets error")
	}
}

func TestStandaloneMiddlewareResolverMissOmitsRoute(t *testing.T) {
	reader, mp := newReaderProvider(t)
	mw, err := NewMiddleware(MiddlewareConfig{
		Config:       Config{MeterProvider: mp},
		RoutePattern: func(*http.Request) (string, bool) { return "", false },
	})
	if err != nil {
		t.Fatalf("NewMiddleware: %v", err)
	}
	mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
	dp := collectMetrics(t, reader)["http.server.request.duration"].Data.(metricdata.Histogram[float64]).DataPoints[0]
	if hasAttribute(dp.Attributes, "http.route") {
		t.Fatalf("route should be omitted: %v", dp.Attributes.ToSlice())
	}
}

type basicWriter struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (w *basicWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *basicWriter) Write(p []byte) (int, error) { return w.body.Write(p) }
func (w *basicWriter) WriteHeader(code int)        { w.status = code }

type flushableWriter struct {
	*basicWriter
	flushed bool
}

func (w *flushableWriter) Flush() { w.flushed = true }

type hijackableWriter struct {
	*basicWriter
	called bool
	err    error
}

func (w *hijackableWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.called = true
	return nil, nil, w.err
}

type pushableWriter struct {
	*basicWriter
	called bool
	err    error
}

func (w *pushableWriter) Push(target string, opts *http.PushOptions) error {
	w.called = true
	return w.err
}

type readFromWriter struct {
	*basicWriter
	called bool
	n      int64
	err    error
}

func (w *readFromWriter) ReadFrom(r io.Reader) (int64, error) {
	w.called = true
	_, _ = io.Copy(io.Discard, r)
	return w.n, w.err
}

func TestStandaloneResponseWriterMethods(t *testing.T) {
	t.Run("unwrap", func(t *testing.T) {
		base := &basicWriter{}
		w := &responseWriter{ResponseWriter: base}
		if w.Unwrap() != base {
			t.Fatal("Unwrap did not return underlying writer")
		}
	})

	t.Run("write header informational and final", func(t *testing.T) {
		base := &basicWriter{}
		w := &responseWriter{ResponseWriter: base}
		w.WriteHeader(http.StatusEarlyHints)
		if w.statusCode != 0 || w.committed || base.status != http.StatusEarlyHints {
			t.Fatalf("informational changed final state: %+v", w)
		}
		w.WriteHeader(http.StatusSwitchingProtocols)
		if w.statusCode != http.StatusSwitchingProtocols || !w.committed {
			t.Fatalf("101 state: %+v", w)
		}
	})

	t.Run("write sets implicit status and keeps explicit status", func(t *testing.T) {
		base := &basicWriter{}
		w := &responseWriter{ResponseWriter: base}
		if _, err := w.Write([]byte("abc")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if w.statusCode != http.StatusOK || w.size != 3 || !w.committed {
			t.Fatalf("implicit write state = %+v", w)
		}
		w2 := &responseWriter{ResponseWriter: &basicWriter{}}
		w2.statusCode = http.StatusAccepted
		w2.committed = true
		if _, err := w2.Write([]byte("abcd")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if w2.statusCode != http.StatusAccepted || w2.size != 4 {
			t.Fatalf("explicit write state = %+v", w2)
		}
	})

	t.Run("flush", func(t *testing.T) {
		flushable := &flushableWriter{basicWriter: &basicWriter{}}
		w := &responseWriter{ResponseWriter: flushable}
		w.Flush()
		if !flushable.flushed || !w.committed || w.statusCode != http.StatusOK {
			t.Fatalf("flush state: flushed=%v committed=%v status=%d", flushable.flushed, w.committed, w.statusCode)
		}
		// A final status written after a flush must not replace the implicit 200.
		w.WriteHeader(http.StatusInternalServerError)
		if w.statusCode != http.StatusOK || flushable.status != 0 {
			t.Fatalf("post-flush WriteHeader changed status: wrapper=%d underlying=%d", w.statusCode, flushable.status)
		}
		// Duplicate final WriteHeader calls are ignored.
		w2 := &responseWriter{ResponseWriter: &basicWriter{}}
		w2.WriteHeader(http.StatusCreated)
		w2.WriteHeader(http.StatusInternalServerError)
		if w2.statusCode != http.StatusCreated {
			t.Fatalf("duplicate WriteHeader changed status: %d", w2.statusCode)
		}
		plain := &responseWriter{ResponseWriter: &basicWriter{}}
		plain.Flush()
		if plain.committed || plain.statusCode != 0 {
			t.Fatal("unflushable writer should not be marked committed or status")
		}
	})

	t.Run("hijack", func(t *testing.T) {
		plain := &responseWriter{ResponseWriter: &basicWriter{}}
		if _, _, err := plain.Hijack(); err == nil {
			t.Fatal("expected unsupported hijack error")
		}
		plain.committed = false

		hj := &hijackableWriter{basicWriter: &basicWriter{}}
		w := &responseWriter{ResponseWriter: hj}
		if _, _, err := w.Hijack(); err != nil || !hj.called || !w.committed {
			t.Fatalf("hijack success: err=%v called=%v committed=%v", err, hj.called, w.committed)
		}

		failing := &hijackableWriter{basicWriter: &basicWriter{}, err: errors.New("hijack failed")}
		wf := &responseWriter{ResponseWriter: failing}
		if _, _, err := wf.Hijack(); err == nil || wf.committed {
			t.Fatalf("hijack error: err=%v committed=%v", err, wf.committed)
		}
	})

	t.Run("push", func(t *testing.T) {
		plain := &responseWriter{ResponseWriter: &basicWriter{}}
		if err := plain.Push("/x", nil); !errors.Is(err, http.ErrNotSupported) {
			t.Fatalf("plain Push err = %v", err)
		}
		pusher := &pushableWriter{basicWriter: &basicWriter{}}
		w := &responseWriter{ResponseWriter: pusher}
		if err := w.Push("/x", &http.PushOptions{Method: http.MethodGet}); err != nil || !pusher.called {
			t.Fatalf("Push: err=%v called=%v", err, pusher.called)
		}
		failing := &pushableWriter{basicWriter: &basicWriter{}, err: errors.New("push failed")}
		if err := (&responseWriter{ResponseWriter: failing}).Push("/x", nil); err == nil {
			t.Fatal("expected Push error")
		}
	})

	t.Run("read from", func(t *testing.T) {
		rf := &readFromWriter{basicWriter: &basicWriter{}, n: 5}
		w := &responseWriter{ResponseWriter: rf}
		n, err := w.ReadFrom(strings.NewReader("hello"))
		if err != nil || n != 5 || !rf.called || w.statusCode != http.StatusOK || !w.committed {
			t.Fatalf("ReadFrom: n=%d err=%v called=%v state=%+v", n, err, rf.called, w)
		}

		failing := &readFromWriter{basicWriter: &basicWriter{}, err: errors.New("read failed")}
		wf := &responseWriter{ResponseWriter: failing}
		if _, err := wf.ReadFrom(strings.NewReader("x")); err == nil {
			t.Fatal("expected ReadFrom error")
		}

		plainBase := &basicWriter{}
		plain := &responseWriter{ResponseWriter: plainBase}
		if n, err := plain.ReadFrom(strings.NewReader("abc")); err != nil || n != 3 || plain.size != 3 {
			t.Fatalf("fallback ReadFrom: n=%d err=%v size=%d", n, err, plain.size)
		}

		pre := &responseWriter{ResponseWriter: &basicWriter{}, statusCode: http.StatusCreated, committed: true}
		if _, err := pre.ReadFrom(strings.NewReader("a")); err != nil || pre.statusCode != http.StatusCreated {
			t.Fatalf("pre-committed ReadFrom: err=%v status=%d", err, pre.statusCode)
		}
	})
}
