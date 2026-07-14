package loader

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/lock"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

func TestResilientNegativeCacheAvoidsRepeatedDatabaseReads(t *testing.T) {
	server, client := newResilientRedis(t)
	defer server.Close()
	defer client.Close()

	store := &sequenceStore{responses: []storeResponse{{err: storage.ErrNotFound}}}
	loader := newResilientLoader(t, cache.NewMemoryCache(), store, lock.NewRedisLock(client, "negative:lock:"), ResilientConfig{})

	for range 2 {
		if _, err := loader.Load(context.Background(), "missing-product"); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("Load() error = %v, want storage.ErrNotFound", err)
		}
	}
	if calls := store.Calls(); calls != 1 {
		t.Errorf("database calls = %d, want 1 because the absence was cached", calls)
	}
}

func TestResilientServesStaleValueAndRefreshesInBackground(t *testing.T) {
	server, client := newResilientRedis(t)
	defer server.Close()
	defer client.Close()

	store := &sequenceStore{
		responses: []storeResponse{{value: "old value"}, {value: "new value", delay: 80 * time.Millisecond}},
	}
	config := ResilientConfig{FreshTTL: 20 * time.Millisecond, StaleTTL: time.Second}
	loader := newResilientLoader(t, cache.NewMemoryCache(), store, lock.NewRedisLock(client, "stale:lock:"), config)

	if got, err := loader.Load(context.Background(), "product:1"); err != nil || got != "old value" {
		t.Fatalf("initial Load() = %q, %v; want old value, nil", got, err)
	}
	time.Sleep(30 * time.Millisecond)

	started := time.Now()
	got, err := loader.Load(context.Background(), "product:1")
	if err != nil || got != "old value" {
		t.Fatalf("stale Load() = %q, %v; want old value, nil", got, err)
	}
	if elapsed := time.Since(started); elapsed >= 50*time.Millisecond {
		t.Errorf("stale Load() took %s; it should return before the 80ms refresh finishes", elapsed)
	}

	waitFor(t, 500*time.Millisecond, func() bool {
		got, err := loader.Load(context.Background(), "product:1")
		return err == nil && got == "new value"
	})
}

func TestResilientLimitsDifferentKeyDatabaseLoads(t *testing.T) {
	server, client := newResilientRedis(t)
	defer server.Close()
	defer client.Close()

	database := storage.NewFakeDatabase("product data", 50*time.Millisecond)
	loader := newResilientLoader(t, cache.NewMemoryCache(), database, lock.NewRedisLock(client, "limit:lock:"), ResilientConfig{MaxConcurrentLoads: 1, MaxConcurrentLoadsPerKey: 1})

	var wait sync.WaitGroup
	for _, key := range []string{"product:1", "product:2"} {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if _, err := loader.Load(context.Background(), key); err != nil {
				t.Errorf("Load() error = %v", err)
			}
		}()
	}
	wait.Wait()
	if stats := database.Stats(); stats.MaxConcurrency != 1 {
		t.Errorf("maximum database concurrency = %d, want 1", stats.MaxConcurrency)
	}
}

func TestResilientRenewsLeaseDuringSlowDatabaseLoad(t *testing.T) {
	server, client := newResilientRedis(t)
	defer server.Close()
	defer client.Close()

	redisLock := lock.NewRedisLock(client, "renew:lock:")
	countingLock := &extendCountingLock{Distributed: redisLock}
	database := storage.NewFakeDatabase("product data", 80*time.Millisecond)
	loader := newResilientLoader(t, cache.NewMemoryCache(), database, countingLock, ResilientConfig{LockTTL: 15 * time.Millisecond})

	if _, err := loader.Load(context.Background(), "product:1"); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if calls := countingLock.extendCalls.Load(); calls == 0 {
		t.Error("lease Extend() was never called during a database operation longer than the lock TTL")
	}
}

func TestResilientFailsClosedWhenRedisIsUnavailable(t *testing.T) {
	server, client := newResilientRedis(t)
	server.Close()
	defer client.Close()

	loader := newResilientLoader(t, cache.NewRedisCache(client, "down:cache:"), storage.NewFakeDatabase("product data", 0), lock.NewRedisLock(client, "down:lock:"), ResilientConfig{})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := loader.Load(ctx, "product:1"); err == nil {
		t.Error("Load() error = nil with Redis unavailable, want a fail-closed error")
	}
}

func TestResilientEmitsOpenTelemetryMetrics(t *testing.T) {
	server, client := newResilientRedis(t)
	defer server.Close()
	defer client.Close()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	loader := newResilientLoader(t, cache.NewMemoryCache(), storage.NewFakeDatabase("product data", 0), lock.NewRedisLock(client, "metrics:lock:"), ResilientConfig{
		Meter: provider.Meter("test"),
	})

	if _, err := loader.Load(context.Background(), "product:1"); err != nil {
		t.Fatalf("cold Load() error = %v", err)
	}
	if _, err := loader.Load(context.Background(), "product:1"); err != nil {
		t.Fatalf("warm Load() error = %v", err)
	}

	var resourceMetrics metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &resourceMetrics); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	names := make(map[string]bool)
	for _, scope := range resourceMetrics.ScopeMetrics {
		for _, recorded := range scope.Metrics {
			names[recorded.Name] = true
		}
	}
	for _, want := range []string{"cache_hits", "cache_misses", "database_calls", "distributed_lock_wait_ms", "request_duration_ms"} {
		if !names[want] {
			t.Errorf("OpenTelemetry metrics did not include %q", want)
		}
	}
}

func TestResilientRequestTimeoutDoesNotCancelSharedFill(t *testing.T) {
	server, client := newResilientRedis(t)
	defer server.Close()
	defer client.Close()

	database := storage.NewFakeDatabase("product data", 80*time.Millisecond)
	loader := newResilientLoader(t, cache.NewMemoryCache(), database, lock.NewRedisLock(client, "timeout:lock:"), ResilientConfig{
		RequestTimeout: 10 * time.Millisecond,
		FillTimeout:    time.Second,
	})
	if _, err := loader.Load(context.Background(), "product:1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Load() error = %v, want request deadline exceeded", err)
	}

	waitFor(t, 500*time.Millisecond, func() bool { return database.Stats().Calls == 1 && database.Stats().CurrentConcurrency == 0 })
	if got, err := loader.Load(context.Background(), "product:1"); err != nil || got != "product data" {
		t.Errorf("Load() after detached fill = %q, %v; want product data, nil", got, err)
	}
}

func TestJitterDurationStaysInsideConfiguredRange(t *testing.T) {
	const (
		base     = 100 * time.Millisecond
		fraction = 0.1
	)
	for range 100 {
		got := jitterDuration(base, fraction)
		if got < 90*time.Millisecond || got > 110*time.Millisecond {
			t.Errorf("jitterDuration() = %s, want within [90ms, 110ms]", got)
		}
	}
}

func newResilientRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	server, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), DialTimeout: 20 * time.Millisecond, MaxRetries: 0})
	return server, client
}

func newResilientLoader(t *testing.T, cache cache.StaleCache, store storage.Store, distributedLock lock.Distributed, override ResilientConfig) *Resilient {
	t.Helper()
	config := ResilientConfig{
		FreshTTL:      time.Minute,
		StaleTTL:      time.Minute,
		NegativeTTL:   time.Minute,
		TTLJitter:     0.1,
		LockTTL:       200 * time.Millisecond,
		WaitTimeout:   time.Second,
		RetryInterval: 5 * time.Millisecond,
		FillTimeout:   time.Second,
	}
	if override.FreshTTL != 0 {
		config.FreshTTL = override.FreshTTL
	}
	if override.StaleTTL != 0 {
		config.StaleTTL = override.StaleTTL
	}
	if override.NegativeTTL != 0 {
		config.NegativeTTL = override.NegativeTTL
	}
	if override.LockTTL != 0 {
		config.LockTTL = override.LockTTL
	}
	if override.WaitTimeout != 0 {
		config.WaitTimeout = override.WaitTimeout
	}
	if override.RetryInterval != 0 {
		config.RetryInterval = override.RetryInterval
	}
	if override.FillTimeout != 0 {
		config.FillTimeout = override.FillTimeout
	}
	if override.RequestTimeout != 0 {
		config.RequestTimeout = override.RequestTimeout
	}
	config.MaxConcurrentLoads = override.MaxConcurrentLoads
	config.MaxConcurrentLoadsPerKey = override.MaxConcurrentLoadsPerKey
	config.Meter = override.Meter

	loader, err := NewResilient(cache, store, distributedLock, config)
	if err != nil {
		t.Fatalf("NewResilient() error = %v", err)
	}
	return loader
}

type storeResponse struct {
	value string
	err   error
	delay time.Duration
}

type sequenceStore struct {
	mu        sync.Mutex
	responses []storeResponse
	calls     int
}

func (s *sequenceStore) Get(ctx context.Context, key string) (string, error) {
	s.mu.Lock()
	index := s.calls
	s.calls++
	if index >= len(s.responses) {
		index = len(s.responses) - 1
	}
	response := s.responses[index]
	s.mu.Unlock()

	if response.delay > 0 {
		timer := time.NewTimer(response.delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-timer.C:
		}
	}
	return response.value, response.err
}

func (s *sequenceStore) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type extendCountingLock struct {
	lock.Distributed
	extendCalls atomic.Int32
}

func (l *extendCountingLock) Extend(ctx context.Context, lease lock.Lease, ttl time.Duration) (bool, error) {
	l.extendCalls.Add(1)
	return l.Distributed.Extend(ctx, lease, ttl)
}

func waitFor(t *testing.T, timeout time.Duration, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition was not met before timeout")
}
