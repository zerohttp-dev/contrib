// Package otelstack configures zerohttp's OpenTelemetry logs, traces, and
// metrics from one configuration block.
//
// New returns a Stack containing a trace-correlated JSON logger, OTLP log,
// trace, and metric providers, an HTTP server observer, and an OpenTelemetry
// metrics registry adapter. When Config.Enabled is false, only the JSON stdout
// logger is created and no exporters or background providers are started.
//
// Import it as otelstack to distinguish it from OpenTelemetry packages.
package otelstack
