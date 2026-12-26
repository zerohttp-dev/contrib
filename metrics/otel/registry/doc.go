// Package registry provides an OpenTelemetry implementation of zerohttp's
// metrics.Registry.
//
// The adapter covers context-aware recordings and exemplars, Gather through a
// cumulative ManualReader, collectors, strict and lenient registration, and
// core-compatible cardinality limits. Pass the resulting registry in
// metrics.Config.Registry.
package registry
