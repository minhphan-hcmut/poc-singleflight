package loader

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Metrics is intentionally created from an injected Meter, so an application
// can export it to Prometheus, OTLP, or another OpenTelemetry-compatible
// backend. Histogram backends calculate p95/p99 from request_duration_ms.
type loaderMetrics struct {
	cacheHits       metric.Int64Counter
	cacheMisses     metric.Int64Counter
	cacheStale      metric.Int64Counter
	sharedRequests  metric.Int64Counter
	lockWait        metric.Float64Histogram
	lockFailures    metric.Int64Counter
	databaseCalls   metric.Int64Counter
	requestDuration metric.Float64Histogram
}

func newLoaderMetrics(meter metric.Meter) (loaderMetrics, error) {
	if meter == nil {
		meter = otel.Meter("github.com/minhphan-hcmut/poc-singleflight/loader")
	}

	cacheHits, err := meter.Int64Counter("cache_hits")
	if err != nil {
		return loaderMetrics{}, err
	}
	cacheMisses, err := meter.Int64Counter("cache_misses")
	if err != nil {
		return loaderMetrics{}, err
	}
	cacheStale, err := meter.Int64Counter("cache_stale_served")
	if err != nil {
		return loaderMetrics{}, err
	}
	sharedRequests, err := meter.Int64Counter("singleflight_shared_requests")
	if err != nil {
		return loaderMetrics{}, err
	}
	lockWait, err := meter.Float64Histogram("distributed_lock_wait_ms", metric.WithUnit("ms"))
	if err != nil {
		return loaderMetrics{}, err
	}
	lockFailures, err := meter.Int64Counter("distributed_lock_acquisition_failures")
	if err != nil {
		return loaderMetrics{}, err
	}
	databaseCalls, err := meter.Int64Counter("database_calls")
	if err != nil {
		return loaderMetrics{}, err
	}
	requestDuration, err := meter.Float64Histogram("request_duration_ms", metric.WithUnit("ms"))
	if err != nil {
		return loaderMetrics{}, err
	}

	return loaderMetrics{
		cacheHits:       cacheHits,
		cacheMisses:     cacheMisses,
		cacheStale:      cacheStale,
		sharedRequests:  sharedRequests,
		lockWait:        lockWait,
		lockFailures:    lockFailures,
		databaseCalls:   databaseCalls,
		requestDuration: requestDuration,
	}, nil
}

func (m loaderMetrics) hit(ctx context.Context)   { m.cacheHits.Add(ctx, 1) }
func (m loaderMetrics) miss(ctx context.Context)  { m.cacheMisses.Add(ctx, 1) }
func (m loaderMetrics) stale(ctx context.Context) { m.cacheStale.Add(ctx, 1) }
