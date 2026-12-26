// Package otlp configures an OpenTelemetry log provider with OTLP gRPC or
// HTTP exporters and returns an slog.Handler suitable for zerohttp.
//
// The handler filters by minimum level and bridges zerohttp trace context into
// the OpenTelemetry context so OTLP LogRecords carry TraceID, SpanID, and
// TraceFlags even when the tracer is not an OpenTelemetry tracer.
package otlp
