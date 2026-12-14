// Package tracer provides an OpenTelemetry implementation of the zerohttp
// tracer interface. Import it as oteltracer to distinguish it from the core
// tracer package.
//
// Query values that carry credentials are redacted from request target and URL
// attributes before they reach OpenTelemetry. The redaction covers the core
// tracer's signature parameter list plus common API key and token spellings
// (api_key, apikey, token), so values survive neither older core releases nor
// attributes set directly by application instrumentation. A malformed query is
// reduced to its path instead of being exported.
package tracer
