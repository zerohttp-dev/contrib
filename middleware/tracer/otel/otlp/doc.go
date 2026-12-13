// Package otlp configures an OpenTelemetry tracer provider with OTLP
// exporters for the zerohttp OpenTelemetry adapter.
//
// The adapter itself lives in go.zerohttp.dev/contrib/middleware/tracer/otel/v2
// and depends only on the OpenTelemetry API. This module adds the SDK and the
// OTLP HTTP and gRPC exporters, so applications that already have a tracer do
// not pull those dependencies.
//
// NewHTTP and NewGRPC return the adapter, a shutdown function, and an error.
// The shutdown function accepts a context and returns the provider's shutdown
// error, so callers can bound the flush and observe failures.
package otlp
