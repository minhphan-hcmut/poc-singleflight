// Package loader contains the cache-aside strategies compared by this POC.
package loader

import (
	"context"
	"time"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

// Naive uses cache-aside loading without any request coalescing. Concurrent
// cache misses for the same key therefore all reach the database.
type Naive struct {
	cache cache.Cache
	store storage.Store
	ttl   time.Duration
}

func NewNaive(cache cache.Cache, store storage.Store, ttl time.Duration) *Naive {
	return &Naive{cache: cache, store: store, ttl: ttl}
}

func (n *Naive) Load(ctx context.Context, key string) (string, error) {
	if value, found, err := n.cache.Get(ctx, key); err == nil && found {
		return value, nil
	}

	value, err := n.store.Get(ctx, key)
	if err != nil {
		return "", err
	}

	// A cache write is best effort: the caller still receives a value if the
	// database succeeded but the cache is temporarily unavailable.
	_ = n.cache.Set(ctx, key, value, n.ttl)
	return value, nil
}
