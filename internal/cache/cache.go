// Package cache defines the cache boundary used by the loader.
package cache

import (
	"context"
	"time"
)

// Cache stores values by key. A cache miss is represented by found == false;
// it is not an error.
type Cache interface {
	Get(ctx context.Context, key string) (value string, found bool, err error)
	Set(ctx context.Context, key, value string, ttl time.Duration) error
}

// Freshness describes whether a cache value is safe to use as-is, can be
// served only as a stale fallback, or does not exist.
type Freshness uint8

const (
	Miss Freshness = iota
	Fresh
	Stale
)

// StaleCache extends Cache for stale-while-revalidate. A value remains stored
// during staleTTL after its fresh lifetime; callers may serve it while a
// separate request refreshes the source of truth.
type StaleCache interface {
	GetWithStale(ctx context.Context, key string) (value string, freshness Freshness, err error)
	SetWithStale(ctx context.Context, key, value string, freshTTL, staleTTL time.Duration) error
}
