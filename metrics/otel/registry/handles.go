package registry

import (
	"context"

	"go.opentelemetry.io/otel/metric"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
)

var (
	_ zhmetrics.Counter          = (*counterHandle)(nil)
	_ zhmetrics.ContextCounter   = (*counterHandle)(nil)
	_ zhmetrics.Gauge            = (*gaugeHandle)(nil)
	_ zhmetrics.ContextGauge     = (*gaugeHandle)(nil)
	_ zhmetrics.Histogram        = (*histogramHandle)(nil)
	_ zhmetrics.ContextHistogram = (*histogramHandle)(nil)
)

type counterHandle struct {
	desc   *descriptor
	series *series
}

func (c *counterHandle) Inc() { c.IncContext(context.Background()) }

func (c *counterHandle) Add(val float64) { c.AddContext(context.Background(), val) }

func (c *counterHandle) WithLabelValues(values ...string) zhmetrics.Counter {
	return c
}

func (c *counterHandle) IncContext(ctx context.Context) { c.AddContext(ctx, 1) }

func (c *counterHandle) AddContext(ctx context.Context, val float64) {
	if !validCounterValue(val) {
		return
	}
	c.desc.counter.Add(exemplarContext(ctx), val, metric.WithAttributeSet(c.series.attrs))
	c.desc.recorded.Store(true)
}

type gaugeHandle struct {
	desc   *descriptor
	series *series
}

func (g *gaugeHandle) Inc() { g.IncContext(context.Background()) }

func (g *gaugeHandle) Dec() { g.DecContext(context.Background()) }

func (g *gaugeHandle) Set(val float64) { g.SetContext(context.Background(), val) }

func (g *gaugeHandle) Add(val float64) { g.AddContext(context.Background(), val) }

func (g *gaugeHandle) Sub(val float64) { g.SubContext(context.Background(), val) }

func (g *gaugeHandle) WithLabelValues(values ...string) zhmetrics.Gauge {
	return g
}

func (g *gaugeHandle) IncContext(ctx context.Context) {
	g.mutate(ctx, func(v float64) (float64, bool) {
		next := v + 1
		return next, validGaugeValue(next)
	})
}

func (g *gaugeHandle) DecContext(ctx context.Context) {
	g.mutate(ctx, func(v float64) (float64, bool) {
		next := v - 1
		return next, validGaugeValue(next)
	})
}

func (g *gaugeHandle) SetContext(ctx context.Context, val float64) {
	if !validGaugeValue(val) {
		return
	}
	g.mutate(ctx, func(float64) (float64, bool) {
		return val, true
	})
}

func (g *gaugeHandle) AddContext(ctx context.Context, val float64) {
	if !validGaugeValue(val) {
		return
	}
	g.mutate(ctx, func(v float64) (float64, bool) {
		next := v + val
		return next, validGaugeValue(next)
	})
}

func (g *gaugeHandle) SubContext(ctx context.Context, val float64) {
	if !validGaugeValue(val) {
		return
	}
	g.mutate(ctx, func(v float64) (float64, bool) {
		next := v - val
		return next, validGaugeValue(next)
	})
}

func (g *gaugeHandle) mutate(ctx context.Context, fn func(float64) (float64, bool)) {
	g.series.gaugeMu.Lock()
	defer g.series.gaugeMu.Unlock()
	next, ok := fn(g.series.gaugeValue)
	if !ok {
		return
	}
	g.series.gaugeValue = next
	g.desc.gauge.Record(exemplarContext(ctx), next, metric.WithAttributeSet(g.series.attrs))
	g.desc.recorded.Store(true)
}

type histogramHandle struct {
	desc   *descriptor
	series *series
}

func (h *histogramHandle) Observe(val float64) {
	h.ObserveContext(context.Background(), val)
}

func (h *histogramHandle) WithLabelValues(values ...string) zhmetrics.Histogram {
	return h
}

func (h *histogramHandle) ObserveContext(ctx context.Context, val float64) {
	if !validHistogramValue(val) {
		return
	}
	h.desc.histogram.Record(exemplarContext(ctx), val, metric.WithAttributeSet(h.series.attrs))
	h.desc.recorded.Store(true)
}

type counterVecHandle struct {
	desc *descriptor
}

var (
	_ zhmetrics.Counter        = (*counterVecHandle)(nil)
	_ zhmetrics.ContextCounter = (*counterVecHandle)(nil)
)

func (c *counterVecHandle) Inc() { c.IncContext(context.Background()) }

func (c *counterVecHandle) Add(val float64) { c.AddContext(context.Background(), val) }

func (c *counterVecHandle) IncContext(ctx context.Context) {
	zhmetrics.CounterInc(ctx, c.desc.getCounter(nil))
}

func (c *counterVecHandle) AddContext(ctx context.Context, val float64) {
	zhmetrics.CounterAdd(ctx, c.desc.getCounter(nil), val)
}

func (c *counterVecHandle) WithLabelValues(values ...string) zhmetrics.Counter {
	return c.desc.getCounter(values)
}

type gaugeVecHandle struct {
	desc *descriptor
}

var (
	_ zhmetrics.Gauge        = (*gaugeVecHandle)(nil)
	_ zhmetrics.ContextGauge = (*gaugeVecHandle)(nil)
)

func (g *gaugeVecHandle) Inc() { g.IncContext(context.Background()) }

func (g *gaugeVecHandle) Dec() { g.DecContext(context.Background()) }

func (g *gaugeVecHandle) Set(val float64) { g.SetContext(context.Background(), val) }

func (g *gaugeVecHandle) Add(val float64) { g.AddContext(context.Background(), val) }

func (g *gaugeVecHandle) Sub(val float64) { g.SubContext(context.Background(), val) }

func (g *gaugeVecHandle) IncContext(ctx context.Context) {
	zhmetrics.GaugeInc(ctx, g.desc.getGauge(nil))
}

func (g *gaugeVecHandle) DecContext(ctx context.Context) {
	zhmetrics.GaugeDec(ctx, g.desc.getGauge(nil))
}

func (g *gaugeVecHandle) SetContext(ctx context.Context, val float64) {
	zhmetrics.GaugeSet(ctx, g.desc.getGauge(nil), val)
}

func (g *gaugeVecHandle) AddContext(ctx context.Context, val float64) {
	zhmetrics.GaugeAdd(ctx, g.desc.getGauge(nil), val)
}

func (g *gaugeVecHandle) SubContext(ctx context.Context, val float64) {
	zhmetrics.GaugeSub(ctx, g.desc.getGauge(nil), val)
}

func (g *gaugeVecHandle) WithLabelValues(values ...string) zhmetrics.Gauge {
	return g.desc.getGauge(values)
}

type histogramVecHandle struct {
	desc *descriptor
}

var (
	_ zhmetrics.Histogram        = (*histogramVecHandle)(nil)
	_ zhmetrics.ContextHistogram = (*histogramVecHandle)(nil)
)

func (h *histogramVecHandle) Observe(val float64) {
	h.ObserveContext(context.Background(), val)
}

func (h *histogramVecHandle) ObserveContext(ctx context.Context, val float64) {
	zhmetrics.HistogramObserve(ctx, h.desc.getHistogram(nil), val)
}

func (h *histogramVecHandle) WithLabelValues(values ...string) zhmetrics.Histogram {
	return h.desc.getHistogram(values)
}

type noopCounter struct{}

func (noopCounter) Inc()                                        {}
func (noopCounter) Add(float64)                                 {}
func (noopCounter) WithLabelValues(...string) zhmetrics.Counter { return noopCounter{} }
func (noopCounter) IncContext(context.Context)                  {}
func (noopCounter) AddContext(context.Context, float64)         {}

type noopGauge struct{}

func (noopGauge) Inc()                                      {}
func (noopGauge) Dec()                                      {}
func (noopGauge) Set(float64)                               {}
func (noopGauge) Add(float64)                               {}
func (noopGauge) Sub(float64)                               {}
func (noopGauge) WithLabelValues(...string) zhmetrics.Gauge { return noopGauge{} }
func (noopGauge) IncContext(context.Context)                {}
func (noopGauge) DecContext(context.Context)                {}
func (noopGauge) SetContext(context.Context, float64)       {}
func (noopGauge) AddContext(context.Context, float64)       {}
func (noopGauge) SubContext(context.Context, float64)       {}

type noopHistogram struct{}

func (noopHistogram) Observe(float64)                               {}
func (noopHistogram) WithLabelValues(...string) zhmetrics.Histogram { return noopHistogram{} }
func (noopHistogram) ObserveContext(context.Context, float64)       {}
