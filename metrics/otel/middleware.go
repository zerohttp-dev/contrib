package metrics

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"reflect"
	"strings"
	"time"

	zlog "go.zerohttp.dev/zerohttp/v2/log"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
)

// NewMiddleware returns a standalone middleware that records OpenTelemetry
// HTTP server metrics. Use app.Use(mw) with a MiddlewareConfig whose
// RoutePattern is usually app.RoutePattern.
func NewMiddleware(cfg MiddlewareConfig) (func(http.Handler) http.Handler, error) {
	if len(cfg.IncludedPaths) > 0 && len(cfg.ExcludedPaths) > 0 {
		panic("metrics/otel: cannot set both ExcludedPaths and IncludedPaths")
	}
	observer, err := NewObserver(cfg.Config)
	if err != nil {
		return nil, err
	}
	return newMiddleware(observer, cfg), nil
}

func newMiddleware(observer zhmetrics.RequestObserver, cfg MiddlewareConfig) func(http.Handler) http.Handler {
	lifecycle, _ := observer.(zhmetrics.RequestLifecycleObserver)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !shouldProcessRequest(r, cfg.IncludedPaths, cfg.ExcludedPaths) {
				next.ServeHTTP(w, r)
				return
			}

			requestSnapshot := r.Clone(r.Context())
			wrapped := &responseWriter{ResponseWriter: w}
			start := time.Now()
			var session zhmetrics.RequestSession
			defer func() {
				rvr := recover()
				ctx := r.Context()
				panicked := rvr != nil
				panicValue := rvr
				if rvr != nil && wrapped.statusCode == 0 && !wrapped.committed {
					wrapped.statusCode = http.StatusInternalServerError
				}
				status := wrapped.statusCode
				if status == 0 {
					status = http.StatusOK
				}
				pattern := safeResolvePattern(ctx, r, cfg.RoutePattern)
				obs := zhmetrics.RequestObservation{
					Request:      requestSnapshot,
					RoutePattern: pattern,
					StatusCode:   status,
					StartTime:    start,
					Duration:     time.Since(start),
					RequestSize:  requestSnapshot.ContentLength,
					ResponseSize: wrapped.size,
					Panicked:     panicked,
					PanicValue:   panicValue,
				}
				if session != nil {
					safeEnd(ctx, session, obs)
				} else {
					safeObserve(ctx, observer, obs)
				}
				if rvr != nil {
					panic(rvr)
				}
			}()
			if lifecycle != nil {
				session = safeStart(r.Context(), lifecycle, requestSnapshot)
				if isNilSession(session) {
					session = nil
				}
			}
			next.ServeHTTP(wrapped, r)
		})
	}
}

func safeStart(ctx context.Context, observer zhmetrics.RequestLifecycleObserver, r *http.Request) (session zhmetrics.RequestSession) {
	defer func() {
		if rvr := recover(); rvr != nil {
			zlog.FromContext(ctx).ErrorContext(ctx, "metrics/otel: observer panicked", "stage", "start", "panic", rvr)
			session = nil
		}
	}()
	return observer.StartRequest(ctx, r)
}

func safeObserve(ctx context.Context, observer zhmetrics.RequestObserver, obs zhmetrics.RequestObservation) {
	defer func() {
		if rvr := recover(); rvr != nil {
			zlog.FromContext(ctx).ErrorContext(ctx, "metrics/otel: observer panicked", "stage", "observe", "panic", rvr)
		}
	}()
	observer.ObserveRequest(ctx, obs)
}

func safeEnd(ctx context.Context, session zhmetrics.RequestSession, obs zhmetrics.RequestObservation) {
	defer func() {
		if rvr := recover(); rvr != nil {
			zlog.FromContext(ctx).ErrorContext(ctx, "metrics/otel: observer panicked", "stage", "end", "panic", rvr)
		}
	}()
	session.End(ctx, obs)
}

func safeResolvePattern(ctx context.Context, r *http.Request, resolver func(*http.Request) (string, bool)) (pattern string) {
	defer func() {
		if rvr := recover(); rvr != nil {
			zlog.FromContext(ctx).ErrorContext(ctx, "metrics/otel: middleware panicked", "stage", "route_pattern", "panic", rvr)
			pattern = ""
		}
	}()
	return resolvePattern(r, resolver)
}

func resolvePattern(r *http.Request, resolver func(*http.Request) (string, bool)) string {
	if resolver != nil {
		if pattern, ok := resolver(r); ok {
			return pattern
		}
		return ""
	}
	pattern := r.Pattern
	if pattern == "" {
		return ""
	}
	if _, path, ok := strings.Cut(pattern, " "); ok {
		if path == "/{$}" {
			return "/"
		}
		return path
	}
	if pattern == "/{$}" {
		return "/"
	}
	if pattern == "/" {
		return ""
	}
	return pattern
}

func shouldProcessRequest(r *http.Request, included, excluded []string) bool {
	if len(included) > 0 {
		forms := requestPathForms(r)
		for _, form := range forms {
			for _, candidate := range pathCandidates(form.path, form.routed) {
				for _, allowed := range included {
					if pathMatches(candidate, allowed) {
						return true
					}
					if prefix, _, ok := versionPrefix(allowed); ok {
						joined := prefix + "/" + strings.TrimPrefix(candidate, "/")
						if pathMatches(joined, allowed) {
							return true
						}
					}
				}
			}
		}
		return false
	}

	path := escapedPath(r)
	if len(excluded) > 0 && strings.HasSuffix(path, "/") && path != "/" {
		trimmed := strings.TrimSuffix(path, "/")
		matched := false
		coveredTrimmed := false
		for _, excludedPath := range excluded {
			if !pathMatches(path, excludedPath) {
				continue
			}
			matched = true
			if pathMatches(trimmed, excludedPath) {
				coveredTrimmed = true
				break
			}
		}
		if matched && !coveredTrimmed {
			return true
		}
	}
	return !matchesAny(path, excluded)
}

type pathForm struct {
	path   string
	routed bool
}

func requestPathForms(r *http.Request) []pathForm {
	forms := make([]pathForm, 0, 2)
	if escaped := escapedPath(r); escaped != "" {
		forms = append(forms, pathForm{path: escaped, routed: true})
	}
	if r != nil && r.URL != nil && r.URL.Path != "" {
		forms = append(forms, pathForm{path: r.URL.Path, routed: true})
	}
	return forms
}

func escapedPath(r *http.Request) string {
	if r == nil || r.URL == nil {
		return ""
	}
	return r.URL.EscapedPath()
}

func pathCandidates(path string, stripVersion bool) []string {
	candidates := []string{path}
	add := func(candidate string) {
		if candidate != "" && candidate != path {
			candidates = append(candidates, candidate)
		}
	}
	if strings.HasSuffix(path, "/") && path != "/" {
		add(strings.TrimSuffix(path, "/"))
	} else if path != "/" {
		add(path + "/")
	}
	if stripVersion {
		if _, rest, ok := versionPrefix(path); ok {
			if rest == "" {
				rest = "/"
			}
			add(rest)
			if strings.HasSuffix(rest, "/") && rest != "/" {
				add(strings.TrimSuffix(rest, "/"))
			}
		}
	}
	return candidates
}

func versionPrefix(path string) (prefix, rest string, ok bool) {
	if len(path) < 2 || path[0] != '/' {
		return "", "", false
	}
	i := 1
	if path[i] == 'v' || path[i] == 'V' {
		i++
		if i >= len(path) || path[i] < '0' || path[i] > '9' {
			return "", "", false
		}
	} else if path[i] < '0' || path[i] > '9' {
		return "", "", false
	}
	startDigits := i
	for i < len(path) && path[i] >= '0' && path[i] <= '9' {
		i++
	}
	if i == startDigits || (i != len(path) && path[i] != '/') {
		return "", "", false
	}
	return path[:i], path[i:], true
}

func matchesAny(path string, patterns []string) bool {
	for _, pattern := range patterns {
		if pathMatches(path, pattern) {
			return true
		}
	}
	return false
}

func pathMatches(requestPath, pattern string) bool {
	if pattern == requestPath {
		return true
	}
	if base, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(requestPath, base)
	}
	if base, ok := strings.CutSuffix(pattern, "/"); ok {
		if requestPath == base {
			return true
		}
		return strings.HasPrefix(requestPath, pattern)
	}
	return false
}

type responseWriter struct {
	http.ResponseWriter
	statusCode int
	size       int64
	committed  bool
}

func (w *responseWriter) WriteHeader(code int) {
	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	if w.committed {
		return
	}
	w.statusCode = code
	w.committed = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *responseWriter) Write(p []byte) (int, error) {
	if w.statusCode == 0 {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(p)
	w.size += int64(n)
	return n, err
}

func (w *responseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *responseWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		if w.statusCode == 0 {
			w.statusCode = http.StatusOK
		}
		w.committed = true
		flusher.Flush()
	}
}

func (w *responseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("metrics/otel: underlying ResponseWriter does not support hijacking")
	}
	conn, rw, err := hijacker.Hijack()
	if err == nil {
		w.committed = true
	}
	return conn, rw, err
}

func (w *responseWriter) Push(target string, opts *http.PushOptions) error {
	pusher, ok := w.ResponseWriter.(http.Pusher)
	if !ok {
		return http.ErrNotSupported
	}
	return pusher.Push(target, opts)
}

func (w *responseWriter) ReadFrom(r io.Reader) (int64, error) {
	if w.statusCode == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if rf, ok := w.ResponseWriter.(io.ReaderFrom); ok {
		n, err := rf.ReadFrom(r)
		w.size += n
		return n, err
	}
	n, err := io.Copy(struct{ io.Writer }{w}, r)
	return n, err
}

func isNilSession(session zhmetrics.RequestSession) bool {
	if session == nil {
		return true
	}
	v := reflect.ValueOf(session)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
