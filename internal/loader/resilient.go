package loader

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/singleflight"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/lock"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

// ResilientConfig is the production-oriented Stage 5 configuration. The
// request timeout bounds one caller's wait; the independent fill timeout lets
// a shared cache fill complete even when its original caller disconnects.
type ResilientConfig struct {
	FreshTTL       time.Duration
	StaleTTL       time.Duration
	NegativeTTL    time.Duration
	TTLJitter      float64
	LockTTL        time.Duration
	WaitTimeout    time.Duration
	RetryInterval  time.Duration
	RequestTimeout time.Duration
	FillTimeout    time.Duration

	MaxConcurrentLoads       int
	MaxConcurrentLoadsPerKey int
	Meter                    metric.Meter
}

// Resilient is Stage 5. It adds negative caching, TTL jitter,
// stale-while-revalidate, timeout-aware singleflight, distributed lease
// renewal, local load backpressure, and OpenTelemetry metrics to Stage 4.
type Resilient struct {
	cache  cache.StaleCache
	store  storage.Store
	lock   lock.Distributed
	config ResilientConfig

	limiter *loadLimiter
	metrics loaderMetrics
	group   singleflight.Group
}

type cacheRecord struct {
	Found bool   `json:"found"`
	Value string `json:"value,omitempty"`
}

var (
	ttlRandMu sync.Mutex
	ttlRand   = rand.New(rand.NewSource(time.Now().UnixNano()))
)

func NewResilient(cache cache.StaleCache, store storage.Store, distributedLock lock.Distributed, config ResilientConfig) (*Resilient, error) {
	if cache == nil || store == nil || distributedLock == nil {
		return nil, errors.New("cache, store, and distributed lock are required")
	}
	if config.FreshTTL <= 0 || config.NegativeTTL <= 0 || config.LockTTL <= 0 || config.WaitTimeout <= 0 || config.RetryInterval <= 0 || config.FillTimeout <= 0 {
		return nil, errors.New("fresh, negative, lock, wait, retry, and fill durations must be positive")
	}
	if config.StaleTTL < 0 {
		return nil, errors.New("stale TTL cannot be negative")
	}
	if config.TTLJitter < 0 || config.TTLJitter >= 1 {
		return nil, errors.New("TTL jitter must be in [0, 1)")
	}
	if config.RequestTimeout < 0 {
		return nil, errors.New("request timeout cannot be negative")
	}

	limiter, err := newLoadLimiter(config.MaxConcurrentLoads, config.MaxConcurrentLoadsPerKey)
	if err != nil {
		return nil, err
	}
	metrics, err := newLoaderMetrics(config.Meter)
	if err != nil {
		return nil, fmt.Errorf("create OpenTelemetry metrics: %w", err)
	}
	return &Resilient{cache: cache, store: store, lock: distributedLock, config: config, limiter: limiter, metrics: metrics}, nil
}

func (s *Resilient) Load(ctx context.Context, key string) (value string, err error) {
	started := time.Now()
	defer func() {
		s.metrics.requestDuration.Record(context.Background(), float64(time.Since(started).Microseconds())/1000)
	}()

	if s.config.RequestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.config.RequestTimeout)
		defer cancel()
	}

	record, freshness, err := s.readCache(ctx, key)
	if err != nil {
		return "", err
	}
	switch freshness {
	case cache.Fresh:
		return record.result()
	case cache.Stale:
		// Stale callers never wait for storage. Exactly one local goroutine and
		// one distributed lease owner perform the refresh work.
		s.refreshAsync(key)
		return record.result()
	}

	resultCh := s.group.DoChan(key, func() (any, error) {
		fillCtx, cancel := context.WithTimeout(context.Background(), s.config.FillTimeout)
		defer cancel()
		return s.loadMissing(fillCtx, key)
	})
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case result := <-resultCh:
		if result.Shared {
			s.metrics.sharedRequests.Add(ctx, 1)
		}
		if result.Err != nil {
			return "", result.Err
		}
		record, ok := result.Val.(cacheRecord)
		if !ok {
			return "", fmt.Errorf("singleflight result for key %q has type %T, want cacheRecord", key, result.Val)
		}
		return record.result()
	}
}

func (s *Resilient) readCache(ctx context.Context, key string) (cacheRecord, cache.Freshness, error) {
	payload, freshness, err := s.cache.GetWithStale(ctx, key)
	if err != nil {
		return cacheRecord{}, cache.Miss, err
	}
	switch freshness {
	case cache.Miss:
		s.metrics.miss(ctx)
		return cacheRecord{}, cache.Miss, nil
	case cache.Fresh:
		s.metrics.hit(ctx)
	case cache.Stale:
		s.metrics.stale(ctx)
	}

	var record cacheRecord
	if err := json.Unmarshal([]byte(payload), &record); err != nil {
		return cacheRecord{}, cache.Miss, fmt.Errorf("decode cached value for key %q: %w", key, err)
	}
	return record, freshness, nil
}

func (s *Resilient) loadMissing(ctx context.Context, key string) (cacheRecord, error) {
	waitCtx, cancel := context.WithTimeout(ctx, s.config.WaitTimeout)
	defer cancel()
	waitStarted := time.Now()
	defer func() {
		s.metrics.lockWait.Record(context.Background(), float64(time.Since(waitStarted).Microseconds())/1000)
	}()

	for {
		record, freshness, err := s.readCache(waitCtx, key)
		if err != nil {
			return cacheRecord{}, err
		}
		if freshness != cache.Miss {
			return record, nil
		}

		lease, acquired, err := s.lock.TryAcquire(waitCtx, key, s.config.LockTTL)
		if err != nil {
			return cacheRecord{}, err
		}
		if acquired {
			return s.loadAsOwner(waitCtx, key, lease)
		}
		s.metrics.lockFailures.Add(waitCtx, 1)
		if err := waitForRetry(waitCtx, jitterDuration(s.config.RetryInterval, 0.2)); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return cacheRecord{}, fmt.Errorf("%w for key %q", ErrDistributedWaitTimeout, key)
			}
			return cacheRecord{}, err
		}
	}
}

func (s *Resilient) loadAsOwner(ctx context.Context, key string, lease lock.Lease) (cacheRecord, error) {
	stopRenewal := s.renewLease(lease)
	defer stopRenewal()
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = s.lock.Release(releaseCtx, lease)
	}()

	// A previous owner may have completed between TryAcquire and this point.
	// Only a fresh entry stops this owner: a stale entry must be refreshed.
	record, freshness, err := s.readCache(ctx, key)
	if err != nil {
		return cacheRecord{}, err
	}
	if freshness == cache.Fresh {
		return record, nil
	}

	releaseLoad, err := s.limiter.Acquire(ctx, key)
	if err != nil {
		return cacheRecord{}, err
	}
	defer releaseLoad()

	s.metrics.databaseCalls.Add(ctx, 1)
	value, err := s.store.Get(ctx, key)
	if errors.Is(err, storage.ErrNotFound) {
		record = cacheRecord{Found: false}
		if err := s.writeCache(ctx, key, record, s.config.NegativeTTL, 0); err != nil {
			return cacheRecord{}, err
		}
		return record, nil
	}
	if err != nil {
		return cacheRecord{}, err
	}

	record = cacheRecord{Found: true, Value: value}
	if err := s.writeCache(ctx, key, record, s.config.FreshTTL, s.config.StaleTTL); err != nil {
		return cacheRecord{}, err
	}
	return record, nil
}

func (s *Resilient) refreshAsync(key string) {
	go func() {
		// DoChan means a stale caller returns immediately even when this joins an
		// existing foreground cache fill.
		resultCh := s.group.DoChan(key, func() (any, error) {
			fillCtx, cancel := context.WithTimeout(context.Background(), s.config.FillTimeout)
			defer cancel()
			return s.refresh(fillCtx, key)
		})
		<-resultCh
	}()
}

func (s *Resilient) refresh(ctx context.Context, key string) (cacheRecord, error) {
	record, freshness, err := s.readCache(ctx, key)
	if err != nil || freshness == cache.Fresh {
		return record, err
	}

	lease, acquired, err := s.lock.TryAcquire(ctx, key, s.config.LockTTL)
	if err != nil {
		return cacheRecord{}, err
	}
	if !acquired {
		s.metrics.lockFailures.Add(ctx, 1)
		return record, nil
	}
	return s.loadAsOwner(ctx, key, lease)
}

func (s *Resilient) writeCache(ctx context.Context, key string, record cacheRecord, freshTTL, staleTTL time.Duration) error {
	payload, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode cached value for key %q: %w", key, err)
	}
	return s.cache.SetWithStale(ctx, key, string(payload), jitterDuration(freshTTL, s.config.TTLJitter), staleTTL)
}

func (s *Resilient) renewLease(lease lock.Lease) func() {
	done := make(chan struct{})
	stopped := make(chan struct{})
	interval := s.config.LockTTL / 3
	if interval < time.Millisecond {
		interval = time.Millisecond
	}

	go func() {
		defer close(stopped)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				renewCtx, cancel := context.WithTimeout(context.Background(), time.Second)
				renewed, err := s.lock.Extend(renewCtx, lease, s.config.LockTTL)
				cancel()
				if err != nil || !renewed {
					s.metrics.lockFailures.Add(context.Background(), 1)
					return
				}
			}
		}
	}()

	return func() {
		close(done)
		<-stopped
	}
}

func (r cacheRecord) result() (string, error) {
	if !r.Found {
		return "", storage.ErrNotFound
	}
	return r.Value, nil
}

func jitterDuration(base time.Duration, fraction float64) time.Duration {
	if fraction == 0 || base <= 0 {
		return base
	}
	delta := time.Duration(float64(base) * fraction)
	if delta <= 0 {
		return base
	}
	ttlRandMu.Lock()
	offset := time.Duration(ttlRand.Int63n(int64(delta)*2+1)) - delta
	ttlRandMu.Unlock()
	return base + offset
}
