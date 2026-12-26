package metrics

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/semconv/v1.45.0/httpconv"
	otelTrace "go.opentelemetry.io/otel/trace"
	zlog "go.zerohttp.dev/zerohttp/v2/log"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
	"go.zerohttp.dev/zerohttp/v2/trace"
)

const semconvSchemaURL = semconv.SchemaURL

// NewObserver creates an observer that records OpenTelemetry HTTP server
// metrics. When cfg.RecordActiveRequests is true, the returned value also
// implements metrics.RequestLifecycleObserver; otherwise it does not, so the
// metrics middleware skips StartRequest entirely.
func NewObserver(cfg Config) (zhmetrics.RequestObserver, error) {
	cfg = cfg.withDefaults()
	mp := cfg.MeterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	meterOpts := []metric.MeterOption{
		metric.WithSchemaURL(cfg.SchemaURL),
	}
	if cfg.InstrumentationVersion != "" {
		meterOpts = append(meterOpts, metric.WithInstrumentationVersion(cfg.InstrumentationVersion))
	}
	meter := mp.Meter(cfg.InstrumentationName, meterOpts...)

	var durOpts []metric.Float64HistogramOption
	if cfg.DurationBuckets != nil {
		durOpts = append(durOpts, metric.WithExplicitBucketBoundaries(cfg.DurationBuckets...))
	}
	duration, err := httpconv.NewServerRequestDuration(meter, durOpts...)
	if err != nil {
		return nil, fmt.Errorf("metrics/otel: create duration histogram: %w", err)
	}
	o := &observer{
		cfg:      cfg,
		duration: duration,
	}
	if cfg.RecordBodySize {
		o.requestSize, err = httpconv.NewServerRequestBodySize(meter)
		if err != nil {
			return nil, fmt.Errorf("metrics/otel: create request body size histogram: %w", err)
		}
		o.responseSize, err = httpconv.NewServerResponseBodySize(meter)
		if err != nil {
			return nil, fmt.Errorf("metrics/otel: create response body size histogram: %w", err)
		}
	}
	if !cfg.RecordActiveRequests {
		return o, nil
	}
	active, err := httpconv.NewServerActiveRequests(meter)
	if err != nil {
		return nil, fmt.Errorf("metrics/otel: create active requests counter: %w", err)
	}
	return &lifecycleObserver{observer: o, activeRequests: active}, nil
}

type observer struct {
	cfg          Config
	duration     httpconv.ServerRequestDuration
	requestSize  httpconv.ServerRequestBodySize
	responseSize httpconv.ServerResponseBodySize
}

// ObserveRequest implements metrics.RequestObserver.
func (o *observer) ObserveRequest(ctx context.Context, obs zhmetrics.RequestObservation) {
	if obs.Request == nil {
		return
	}
	if ctx == nil {
		ctx = obs.Request.Context()
	}
	o.record(ctx, obs)
}

func (o *observer) record(ctx context.Context, obs zhmetrics.RequestObservation) {
	req := obs.Request
	ctx = exemplarContext(ctx)
	method := normalizeMethod(req.Method)
	scheme := requestScheme(req, o.cfg.TrustForwardedProto)
	attrs := o.observationAttributes(ctx, req, obs)

	o.duration.Record(ctx, obs.Duration.Seconds(), method, scheme, attrs...)
	if !o.cfg.RecordBodySize {
		return
	}
	if obs.RequestSize >= 0 {
		o.requestSize.Record(ctx, obs.RequestSize, method, scheme, attrs...)
	}
	if obs.ResponseSize >= 0 {
		o.responseSize.Record(ctx, obs.ResponseSize, method, scheme, attrs...)
	}
}

func (o *observer) observationAttributes(ctx context.Context, req *http.Request, obs zhmetrics.RequestObservation) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 8)
	attrs = append(attrs, semconv.HTTPResponseStatusCodeKey.Int(obs.StatusCode))
	if obs.RoutePattern != "" {
		attrs = append(attrs, semconv.HTTPRouteKey.String(obs.RoutePattern))
	}
	if et, ok := errorType(obs); ok {
		attrs = append(attrs, semconv.ErrorTypeKey.String(et))
	}
	if o.cfg.ServerAddress != "" {
		attrs = append(attrs, semconv.ServerAddressKey.String(o.cfg.ServerAddress))
	}
	if o.cfg.ServerPort > 0 {
		attrs = append(attrs, semconv.ServerPortKey.Int(o.cfg.ServerPort))
	}
	if version := protocolVersion(req.Proto); version != "" {
		attrs = append(attrs, semconv.NetworkProtocolVersionKey.String(version))
	}
	attrs = append(attrs, o.safeCustomAttributes(ctx, req, obs)...)
	return attrs
}

func (o *observer) safeCustomAttributes(ctx context.Context, req *http.Request, obs zhmetrics.RequestObservation) (attrs []attribute.KeyValue) {
	if o.cfg.CustomAttributes == nil {
		return nil
	}
	defer func() {
		if rvr := recover(); rvr != nil {
			zlog.FromContext(ctx).ErrorContext(ctx, "metrics/otel: CustomAttributes panicked", "panic", rvr)
			attrs = nil
		}
	}()
	return o.cfg.CustomAttributes(req, obs)
}

type lifecycleObserver struct {
	*observer
	activeRequests httpconv.ServerActiveRequests
}

// StartRequest implements metrics.RequestLifecycleObserver.
func (o *lifecycleObserver) StartRequest(ctx context.Context, req *http.Request) zhmetrics.RequestSession {
	if req == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	attrs := o.activeAttributes(req)
	o.activeRequests.Inst().Add(exemplarContext(ctx), 1, metric.WithAttributes(attrs...))
	return &activeSession{observer: o, attrs: attrs}
}

func (o *lifecycleObserver) activeAttributes(req *http.Request) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 4)
	attrs = append(attrs,
		semconv.HTTPRequestMethodKey.String(string(normalizeMethod(req.Method))),
		attribute.String("url.scheme", requestScheme(req, o.cfg.TrustForwardedProto)),
	)
	if o.cfg.ServerAddress != "" {
		attrs = append(attrs, semconv.ServerAddressKey.String(o.cfg.ServerAddress))
	}
	if o.cfg.ServerPort > 0 {
		attrs = append(attrs, semconv.ServerPortKey.Int(o.cfg.ServerPort))
	}
	return attrs
}

type activeSession struct {
	observer *lifecycleObserver
	attrs    []attribute.KeyValue
}

// End implements metrics.RequestSession.
func (s *activeSession) End(ctx context.Context, obs zhmetrics.RequestObservation) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.observer.activeRequests.Inst().Add(exemplarContext(ctx), -1, metric.WithAttributes(s.attrs...))
	if obs.Request != nil {
		s.observer.record(ctx, obs)
	}
}

func errorType(obs zhmetrics.RequestObservation) (string, bool) {
	if obs.StatusCode >= 400 && obs.StatusCode < 600 {
		return strconv.Itoa(obs.StatusCode), true
	}
	if obs.Panicked {
		if obs.PanicValue != nil {
			return fmt.Sprintf("%T", obs.PanicValue), true
		}
		return "panic", true
	}
	return "", false
}

func normalizeMethod(method string) httpconv.RequestMethodAttr {
	switch method {
	case http.MethodConnect:
		return httpconv.RequestMethodConnect
	case http.MethodDelete:
		return httpconv.RequestMethodDelete
	case http.MethodGet:
		return httpconv.RequestMethodGet
	case http.MethodHead:
		return httpconv.RequestMethodHead
	case http.MethodOptions:
		return httpconv.RequestMethodOptions
	case http.MethodPatch:
		return httpconv.RequestMethodPatch
	case http.MethodPost:
		return httpconv.RequestMethodPost
	case http.MethodPut:
		return httpconv.RequestMethodPut
	case http.MethodTrace:
		return httpconv.RequestMethodTrace
	case "QUERY":
		return httpconv.RequestMethodQuery
	default:
		return httpconv.RequestMethodOther
	}
}

func requestScheme(req *http.Request, trustForwarded bool) string {
	if req.TLS != nil {
		return "https"
	}
	if trustForwarded {
		if proto, _, _ := strings.Cut(req.Header.Get("X-Forwarded-Proto"), ","); proto != "" {
			proto = strings.ToLower(strings.TrimSpace(proto))
			if proto == "http" || proto == "https" {
				return proto
			}
		}
	}
	return "http"
}

func protocolVersion(proto string) string {
	version, ok := strings.CutPrefix(proto, "HTTP/")
	if !ok {
		return ""
	}
	switch version {
	case "1.1", "2", "3":
		return version
	case "2.0":
		return "2"
	case "3.0":
		return "3"
	default:
		return ""
	}
}

func exemplarContext(ctx context.Context) context.Context {
	if otelTrace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}
	tc, ok := trace.SpanContextFromContext(ctx)
	if !ok || !tc.Valid() {
		return ctx
	}
	sc := spanContextFromTraceContext(tc)
	if !sc.IsValid() {
		return ctx
	}
	return otelTrace.ContextWithSpanContext(ctx, sc)
}

func spanContextFromTraceContext(tc trace.TraceContext) otelTrace.SpanContext {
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
