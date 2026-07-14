package cache

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisCache stores values in a shared Redis server. Multiple service
// instances can use the same prefix and Redis database to share cache entries.
type RedisCache struct {
	client redis.Cmdable
	prefix string
}

func NewRedisCache(client redis.Cmdable, prefix string) *RedisCache {
	return &RedisCache{client: client, prefix: prefix}
}

func (c *RedisCache) Get(ctx context.Context, key string) (string, bool, error) {
	value, err := c.client.Get(ctx, c.prefix+key).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}

func (c *RedisCache) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	return c.client.Set(ctx, c.prefix+key, value, ttl).Err()
}

// GetWithStale uses the remaining Redis TTL to distinguish a fresh value from
// one inside its configured stale window. SetWithStale stores the value for
// freshTTL + staleTTL, so it remains available for background refresh.
func (c *RedisCache) GetWithStale(ctx context.Context, key string) (string, Freshness, error) {
	redisKey := c.prefix + key
	value, err := c.client.Get(ctx, redisKey).Result()
	if errors.Is(err, redis.Nil) {
		return "", Miss, nil
	}
	if err != nil {
		return "", Miss, err
	}

	remaining, err := c.client.PTTL(ctx, redisKey).Result()
	if errors.Is(err, redis.Nil) {
		return "", Miss, nil
	}
	if err != nil {
		return "", Miss, err
	}
	// go-redis preserves Redis' sentinel values as -2 (deleted between GET and
	// PTTL) and -1 (no expiry). The latter is a normal fresh cache value.
	if remaining == -2 {
		return "", Miss, nil
	}
	if remaining == -1 {
		return value, Fresh, nil
	}
	if remaining <= 0 {
		return "", Miss, nil
	}

	// The stale boundary is stored in a small companion key. This avoids
	// guessing based on a caller's current configuration after it changes.
	staleWindow, err := c.client.Get(ctx, redisKey+":stale-window").Int64()
	if errors.Is(err, redis.Nil) {
		return value, Fresh, nil
	}
	if err != nil {
		return "", Miss, err
	}
	if remaining <= time.Duration(staleWindow)*time.Millisecond {
		return value, Stale, nil
	}
	return value, Fresh, nil
}

func (c *RedisCache) SetWithStale(ctx context.Context, key, value string, freshTTL, staleTTL time.Duration) error {
	if freshTTL <= 0 {
		return fmt.Errorf("fresh TTL must be positive, got %s", freshTTL)
	}
	if staleTTL < 0 {
		return fmt.Errorf("stale TTL cannot be negative, got %s", staleTTL)
	}

	redisKey := c.prefix + key
	totalTTL := freshTTL + staleTTL
	pipe := c.client.TxPipeline()
	pipe.Set(ctx, redisKey, value, totalTTL)
	pipe.Set(ctx, redisKey+":stale-window", staleTTL.Milliseconds(), totalTTL)
	_, err := pipe.Exec(ctx)
	return err
}
