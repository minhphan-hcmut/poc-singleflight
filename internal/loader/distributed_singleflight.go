package loader

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/lock"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

var ErrDistributedWaitTimeout = errors.New("wait for distributed cache fill timed out")

// DistributedSingleflight combines local request coalescing with a Redis lock
// shared across instances. It is the Stage 4 cache-stampede strategy.
type DistributedSingleflight struct {
	cache cache.Cache
	store storage.Store
	lock  lock.Distributed

	cacheTTL      time.Duration
	lockTTL       time.Duration
	waitTimeout   time.Duration
	retryInterval time.Duration
	group         singleflight.Group
}

func NewDistributedSingleflight(
	cache cache.Cache,
	store storage.Store,
	lock lock.Distributed,
	cacheTTL, lockTTL, waitTimeout, retryInterval time.Duration,
) *DistributedSingleflight {
	return &DistributedSingleflight{
		cache:         cache,
		store:         store,
		lock:          lock,
		cacheTTL:      cacheTTL,
		lockTTL:       lockTTL,
		waitTimeout:   waitTimeout,
		retryInterval: retryInterval,
	}
}

func (s *DistributedSingleflight) Load(ctx context.Context, key string) (string, error) {
	value, found, err := s.cache.Get(ctx, key)
	if err != nil {
		return "", err
	}
	if found {
		return value, nil
	}

	result, err, _ := s.group.Do(key, func() (any, error) {
		return s.loadMissingKey(ctx, key)
	})
	if err != nil {
		return "", err
	}

	value, ok := result.(string)
	if !ok {
		return "", fmt.Errorf("singleflight result for key %q has type %T, want string", key, result)
	}
	return value, nil
}

func (s *DistributedSingleflight) loadMissingKey(ctx context.Context, key string) (string, error) {
	waitCtx, cancel := context.WithTimeout(ctx, s.waitTimeout)
	defer cancel()

	for {
		// Recheck before each lock attempt. A different instance may already
		// have finished its database load and populated shared Redis.
		value, found, err := s.cache.Get(waitCtx, key)
		if err != nil {
			return "", err
		}
		if found {
			return value, nil
		}

		lease, acquired, err := s.lock.TryAcquire(waitCtx, key, s.lockTTL)
		if err != nil {
			return "", err
		}
		if acquired {
			return s.loadAsLockOwner(waitCtx, key, lease)
		}

		if err := waitForRetry(waitCtx, s.retryInterval); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return "", fmt.Errorf("%w for key %q", ErrDistributedWaitTimeout, key)
			}
			return "", err
		}
	}
}

func (s *DistributedSingleflight) loadAsLockOwner(ctx context.Context, key string, lease lock.Lease) (string, error) {
	// Releasing must not depend on the original request context. If it was
	// cancelled after acquisition, the lock should still be released promptly.
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = s.lock.Release(releaseCtx, lease)
	}()

	value, found, err := s.cache.Get(ctx, key)
	if err != nil {
		return "", err
	}
	if found {
		return value, nil
	}

	value, err = s.store.Get(ctx, key)
	if err != nil {
		return "", err
	}
	if err := s.cache.Set(ctx, key, value, s.cacheTTL); err != nil {
		return "", err
	}
	return value, nil
}

func waitForRetry(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
