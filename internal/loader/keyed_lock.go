package loader

import (
	"context"
	"time"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/lock"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

// KeyedLock uses a local lock per cache key to prevent concurrent cold-cache
// loads for that key from all reaching the database.
type KeyedLock struct {
	cache cache.Cache
	store storage.Store
	ttl   time.Duration
	locks *lock.Keyed
}

func NewKeyedLock(cache cache.Cache, store storage.Store, ttl time.Duration) *KeyedLock {
	return &KeyedLock{
		cache: cache,
		store: store,
		ttl:   ttl,
		locks: lock.NewKeyed(),
	}
}

func (l *KeyedLock) Load(ctx context.Context, key string) (string, error) {
	if value, found, err := l.cache.Get(ctx, key); err == nil && found {
		return value, nil
	}

	unlock := l.locks.Lock(key)
	defer unlock()

	// Another request may have loaded the value while this request was waiting
	// for the key lock. Without this second check, calls would be serialized but
	// every caller would still query the database.
	if value, found, err := l.cache.Get(ctx, key); err == nil && found {
		return value, nil
	}

	value, err := l.store.Get(ctx, key)
	if err != nil {
		return "", err
	}

	_ = l.cache.Set(ctx, key, value, l.ttl)
	return value, nil
}
