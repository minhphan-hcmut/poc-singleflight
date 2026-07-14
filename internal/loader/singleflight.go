package loader

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

// Singleflight coalesces concurrent loads for the same key. It has the same
// process-local boundary as KeyedLock, but waiters receive the leader's result
// directly instead of taking the lock one by one to re-read the cache.
type Singleflight struct {
	cache cache.Cache
	store storage.Store
	ttl   time.Duration
	group singleflight.Group
}

func NewSingleflight(cache cache.Cache, store storage.Store, ttl time.Duration) *Singleflight {
	return &Singleflight{cache: cache, store: store, ttl: ttl}
}

func (s *Singleflight) Load(ctx context.Context, key string) (string, error) {
	if value, found, err := s.cache.Get(ctx, key); err == nil && found {
		return value, nil
	}

	result, err, _ := s.group.Do(key, func() (any, error) {
		// A different process may have populated a shared cache after the first
		// cache check, so the leader checks once more before querying storage.
		if value, found, err := s.cache.Get(ctx, key); err == nil && found {
			return value, nil
		}

		value, err := s.store.Get(ctx, key)
		if err != nil {
			return "", err
		}

		_ = s.cache.Set(ctx, key, value, s.ttl)
		return value, nil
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
