package registry

import (
	"context"
	"math"
	"sort"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	otelTrace "go.opentelemetry.io/otel/trace"
	"go.zerohttp.dev/zerohttp/v2/trace"
)

var defaultBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

func normalizeBuckets(buckets []float64) ([]float64, error) {
	if buckets == nil {
		return append([]float64(nil), defaultBuckets...), nil
	}
	out := append([]float64(nil), buckets...)
	for i, b := range out {
		if math.IsNaN(b) || math.IsInf(b, 0) {
			return nil, ErrInvalidBuckets
		}
		if i > 0 && b <= out[i-1] {
			return nil, ErrInvalidBuckets
		}
	}
	return out, nil
}

func isValidOtelName(name string) bool {
	if len(name) == 0 || len(name) > 255 {
		return false
	}
	if !isASCIILetter(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		if !isOtelNameChar(name[i]) {
			return false
		}
	}
	return true
}

func isASCIILetter(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isOtelNameChar(c byte) bool {
	return isASCIILetter(c) || (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-' || c == '/'
}

func sanitizeOtelName(name string) string {
	if isValidOtelName(name) {
		return name
	}
	var b strings.Builder
	for i := 0; i < len(name); i++ {
		if isOtelNameChar(name[i]) {
			b.WriteByte(name[i])
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" {
		out = "metric"
	}
	if !isASCIILetter(out[0]) {
		out = "x_" + out
	}
	if len(out) > 255 {
		out = out[:255]
	}
	return out
}

func defaultMapName(name string) (string, string) {
	unit := ""
	switch {
	case strings.HasSuffix(name, "_seconds"):
		unit = "s"
	case strings.HasSuffix(name, "_bytes"):
		unit = "By"
	}
	return sanitizeOtelName(name), unit
}

type metricKind int

const (
	kindCounter metricKind = iota
	kindGauge
	kindHistogram
)

func labelsFromValues(labelNames, values []string) map[string]string {
	if len(values) == 0 || len(labelNames) == 0 {
		return nil
	}
	n := min(len(values), len(labelNames))
	labels := make(map[string]string, n)
	for i := range n {
		labels[labelNames[i]] = values[i]
	}
	return labels
}

func attrsFromLabels(labels map[string]string) attribute.Set {
	if len(labels) == 0 {
		return attribute.NewSet()
	}
	kvs := make([]attribute.KeyValue, 0, len(labels))
	for k, v := range labels {
		kvs = append(kvs, attribute.String(k, v))
	}
	return attribute.NewSet(kvs...)
}

func labelKeyFromLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		v := labels[k]
		b.WriteString(strconv.Itoa(len(k)))
		b.WriteByte(':')
		b.WriteString(k)
		b.WriteString(strconv.Itoa(len(v)))
		b.WriteByte(':')
		b.WriteString(v)
	}
	return b.String()
}

func labelsFromAttributeSet(set attribute.Set) (map[string]string, bool) {
	if set.Len() == 0 {
		return nil, false
	}
	var labels map[string]string
	for _, kv := range set.ToSlice() {
		key := string(kv.Key)
		if key == "otel.metric.overflow" {
			if kv.Value.AsBool() {
				return nil, true
			}
			continue
		}
		if labels == nil {
			labels = make(map[string]string, set.Len())
		}
		labels[key] = kv.Value.AsString()
	}
	return labels, false
}

func normalizeContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func exemplarContext(ctx context.Context) context.Context {
	ctx = normalizeContext(ctx)
	if otelTrace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}
	tc, ok := trace.SpanContextFromContext(ctx)
	if !ok || !tc.Valid() {
		return ctx
	}
	sc := spanContextFromTraceContext(tc)
	if !sc.IsValid() {
		return ctx
	}
	return otelTrace.ContextWithSpanContext(ctx, sc)
}

func spanContextFromTraceContext(tc trace.TraceContext) otelTrace.SpanContext {
	traceID, err := otelTrace.TraceIDFromHex(tc.TraceID)
	if err != nil {
		return otelTrace.SpanContext{}
	}
	spanID, err := otelTrace.SpanIDFromHex(tc.SpanID)
	if err != nil {
		return otelTrace.SpanContext{}
	}
	traceState, _ := otelTrace.ParseTraceState(tc.TraceState)
	return otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: otelTrace.TraceFlags(tc.Flags),
		TraceState: traceState,
	})
}

func helpOr(help, prefix, name string) string {
	if help != "" {
		return help
	}
	return prefix + name
}

func validCounterValue(v float64) bool {
	return v > 0 && !isSpecial(v)
}

func validGaugeValue(v float64) bool {
	return !isSpecial(v)
}

func validHistogramValue(v float64) bool {
	return v >= 0 && !isSpecial(v)
}

func isSpecial(v float64) bool {
	return math.IsNaN(v) || math.IsInf(v, 0)
}
