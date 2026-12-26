// Package otlp configures an OpenTelemetry MeterProvider with OTLP gRPC or
// HTTP metric exporters for zerohttp.
//
// The observer lives in go.zerohttp.dev/contrib/metrics/otel/v2 and depends
// only on the OpenTelemetry API. The registry adapter lives in
// go.zerohttp.dev/contrib/metrics/otel/registry/v2 and uses OpenTelemetry SDK
// metric data types for its Gather implementation. This module adds the SDK
// and OTLP exporters, and exposes the cumulative ManualReader used by the
// registry adapter's Gather method.
package otlp
