package metrics

import (
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
)

const (
	defaultInstrumentationName = "go.zerohttp.dev/contrib/metrics/otel/observer"
)

// Config configures the OpenTelemetry HTTP server observer and middleware.
type Config struct {
	// MeterProvider supplies instruments. When nil, otel.GetMeterProvider() is
	// used.
	MeterProvider metric.MeterProvider

	// InstrumentationName is the instrumentation scope name.
	// Default: "go.zerohttp.dev/contrib/metrics/otel/observer".
	InstrumentationName    string
	InstrumentationVersion string
	// SchemaURL is the instrumentation schema URL.
	// Default: semconv/v1.45.0 SchemaURL.
	SchemaURL string

	// ServerAddress and ServerPort set server.address and server.port.
	// When unset they are omitted. r.Host is never used automatically because
	// it is client-controlled and can create unbounded cardinality.
	ServerAddress string
	ServerPort    int

	// TrustForwardedProto trusts X-Forwarded-Proto for url.scheme. Enable only
	// behind a trusted proxy. Default: false.
	TrustForwardedProto bool

	// RecordBodySize enables http.server.request.body.size and
	// http.server.response.body.size. Default: false.
	RecordBodySize bool

	// RecordActiveRequests enables http.server.active_requests and makes the
	// observer implement metrics.RequestLifecycleObserver. Default: false.
	RecordActiveRequests bool

	// DurationBuckets overrides the semconv recommended duration buckets when
	// non-nil.
	DurationBuckets []float64

	// CustomAttributes appends attributes to duration and body size records.
	// It may override optional semantic-convention attributes because it is
	// appended after the defaults. http.request.method and url.scheme remain
	// fixed. Called on every record; keep it cheap and low-cardinality.
	CustomAttributes func(r *http.Request, obs zhmetrics.RequestObservation) []attribute.KeyValue
}

// MiddlewareConfig configures the standalone HTTP middleware.
type MiddlewareConfig struct {
	Config
	// RoutePattern resolves the registered route pattern for a request, usually
	// app.RoutePattern. Default: nil, which falls back to r.Pattern.
	RoutePattern  func(r *http.Request) (string, bool)
	ExcludedPaths []string
	IncludedPaths []string
}

func (c Config) withDefaults() Config {
	if c.InstrumentationName == "" {
		c.InstrumentationName = defaultInstrumentationName
	}
	if c.SchemaURL == "" {
		c.SchemaURL = semconvSchemaURL
	}
	if c.DurationBuckets != nil {
		c.DurationBuckets = append([]float64(nil), c.DurationBuckets...)
	}
	return c
}
