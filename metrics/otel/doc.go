// Package metrics provides OpenTelemetry HTTP server instrumentation for
// zerohttp using the stable HTTP semantic conventions.
//
// NewObserver returns a core metrics.RequestObserver that records RED metrics
// (rate, errors, duration) as http.server.request.duration, optional body size
// histograms, and the optional http.server.active_requests counter. Pass it in
// metrics.Config.Observer.
//
// When RecordActiveRequests is enabled, the returned value also implements
// metrics.RequestLifecycleObserver and tracks active requests with a session
// token so start and end attribute sets cannot drift.
//
// NewMiddleware exposes the same instrumentation as a standalone middleware
// for use with app.Use when the core observer hook is not used.
package metrics
