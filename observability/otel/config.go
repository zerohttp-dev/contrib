package otelstack

import (
	"io"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// Config configures the OpenTelemetry stack. The field names mirror the
// unified [otel] configuration block used by zerohttp examples and starter
// projects.
type Config struct {
	// Enabled starts OTLP log, trace, and metric exporters. When false, New
	// returns only a trace-correlated JSON stdout logger and no providers.
	Enabled bool

	// ServiceName is the service.name resource attribute. Required when
	// Enabled is true.
	ServiceName string

	// ServiceInstanceID is the service.instance.id resource attribute.
	// Empty uses the hostname, falling back to pid-<pid>. It overrides any
	// service.instance.id supplied in ResourceAttributes.
	ServiceInstanceID string

	// Protocol is the OTLP transport, "grpc" or "http". Empty means "grpc".
	Protocol string

	// Endpoint is the OTLP collector address in host:port form. Empty uses
	// the OTLP exporter default or OTEL_EXPORTER_OTLP_* environment variables.
	Endpoint string

	// Insecure disables TLS for OTLP exports.
	Insecure bool

	// ExportInterval is the batch export interval for logs, traces, and
	// metrics. Zero uses each SDK signal's default.
	ExportInterval time.Duration

	// LogLevel filters both stdout JSON logs and OTLP log records. Zero means
	// slog.LevelInfo.
	LogLevel slog.Level

	// LogWriter receives JSON logs. Nil uses os.Stdout.
	LogWriter io.Writer

	// ResourceAttributes adds attributes to the resource shared by logs,
	// traces, and metrics.
	ResourceAttributes []attribute.KeyValue
}
