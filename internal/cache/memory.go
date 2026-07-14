package cache

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type entry struct {
	value      string
	expiresAt  time.Time
	freshUntil time.Time
	staleUntil time.Time
}

// MemoryCache is a concurrency-safe cache for local tests and the Iteration 0
// demonstration. It is intentionally not shared between service instances.
type MemoryCache struct {
	mu      sync.Mutex
	entries map[string]entry
}

func NewMemoryCache() *MemoryCache {
	return &MemoryCache{entries: make(map[string]entry)}
}

func (c *MemoryCache) Get(ctx context.Context, key string) (string, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	entry, found := c.entries[key]
	if !found {
		return "", false, nil
	}
	if !entry.expiresAt.IsZero() && !time.Now().Before(entry.expiresAt) {
		delete(c.entries, key)
		return "", false, nil
	}

	return entry.value, true, nil
}

func (c *MemoryCache) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl)
	}

	c.mu.Lock()
	c.entries[key] = entry{value: value, expiresAt: expiresAt}
	c.mu.Unlock()
	return nil
}

func (c *MemoryCache) GetWithStale(ctx context.Context, key string) (string, Freshness, error) {
	if err := ctx.Err(); err != nil {
		return "", Miss, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	entry, found := c.entries[key]
	if !found {
		return "", Miss, nil
	}
	now := time.Now()
	if !entry.staleUntil.IsZero() {
		if !now.Before(entry.staleUntil) {
			delete(c.entries, key)
			return "", Miss, nil
		}
		if now.Before(entry.freshUntil) {
			return entry.value, Fresh, nil
		}
		return entry.value, Stale, nil
	}
	if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
		delete(c.entries, key)
		return "", Miss, nil
	}
	return entry.value, Fresh, nil
}

func (c *MemoryCache) SetWithStale(ctx context.Context, key, value string, freshTTL, staleTTL time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if freshTTL <= 0 {
		return fmt.Errorf("fresh TTL must be positive, got %s", freshTTL)
	}
	if staleTTL < 0 {
		return fmt.Errorf("stale TTL cannot be negative, got %s", staleTTL)
	}

	now := time.Now()
	c.mu.Lock()
	c.entries[key] = entry{
		value:      value,
		freshUntil: now.Add(freshTTL),
		staleUntil: now.Add(freshTTL + staleTTL),
	}
	c.mu.Unlock()
	return nil
}
