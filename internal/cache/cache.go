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
