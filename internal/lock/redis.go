package lock

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Distributed coordinates a lock shared by multiple service instances.
type Distributed interface {
	TryAcquire(ctx context.Context, key string, ttl time.Duration) (Lease, bool, error)
	Extend(ctx context.Context, lease Lease, ttl time.Duration) (bool, error)
	Release(ctx context.Context, lease Lease) (bool, error)
}

// Lease is the proof that a caller owns a distributed lock. Its fields are
// deliberately private so callers can only release a lease they acquired.
type Lease struct {
	redisKey string
	token    string
}

// RedisLock implements a single-Redis distributed lock. It is suitable for
// coordinating cache fills when Redis is already the shared cache dependency.
type RedisLock struct {
	client redis.Cmdable
	prefix string
}

func NewRedisLock(client redis.Cmdable, prefix string) *RedisLock {
	return &RedisLock{client: client, prefix: prefix}
}

// TryAcquire atomically stores a unique ownership token only when no lock is
// held. Redis removes the lock automatically after ttl if the owner crashes.
func (l *RedisLock) TryAcquire(ctx context.Context, key string, ttl time.Duration) (Lease, bool, error) {
	if ttl <= 0 {
		return Lease{}, false, fmt.Errorf("lock TTL must be positive, got %s", ttl)
	}
	token, err := newToken()
	if err != nil {
		return Lease{}, false, err
	}

	redisKey := l.prefix + key
	acquired, err := l.client.SetNX(ctx, redisKey, token, ttl).Result()
	if err != nil {
		return Lease{}, false, err
	}
	if !acquired {
		return Lease{}, false, nil
	}
	return Lease{redisKey: redisKey, token: token}, true, nil
}

// Release deletes the lock only when its stored token matches this lease. The
// Lua script is atomic, so an expired owner cannot delete a newer owner's lock.
func (l *RedisLock) Release(ctx context.Context, lease Lease) (bool, error) {
	const releaseScript = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
`

	deleted, err := l.client.Eval(ctx, releaseScript, []string{lease.redisKey}, lease.token).Int()
	if err != nil {
		return false, err
	}
	return deleted == 1, nil
}

// Extend renews a lease only while this caller still owns it. Cache fills that
// can outlive the original TTL should renew periodically to avoid a second
// owner starting the same slow database query.
func (l *RedisLock) Extend(ctx context.Context, lease Lease, ttl time.Duration) (bool, error) {
	const extendScript = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`

	renewed, err := l.client.Eval(ctx, extendScript, []string{lease.redisKey}, lease.token, ttl.Milliseconds()).Int()
	if err != nil {
		return false, err
	}
	return renewed == 1, nil
}

func newToken() (string, error) {
	bytes := make([]byte, 16)
	if _, err := cryptorand.Read(bytes); err != nil {
		return "", fmt.Errorf("generate Redis lock token: %w", err)
	}
	return hex.EncodeToString(bytes), nil
}
