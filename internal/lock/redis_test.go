package lock

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRedisLockOnlyOwnerCanRelease(t *testing.T) {
	server, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer server.Close()

	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	redisLock := NewRedisLock(client, "lock:")

	lease, acquired, err := redisLock.TryAcquire(context.Background(), "product:1", time.Second)
	if err != nil || !acquired {
		t.Fatalf("TryAcquire() = acquired %t, error %v; want true, nil", acquired, err)
	}

	wrongLease := lease
	wrongLease.token = "not-the-owner"
	if released, err := redisLock.Release(context.Background(), wrongLease); err != nil || released {
		t.Fatalf("Release(wrong owner) = released %t, error %v; want false, nil", released, err)
	}
	if _, acquired, err := redisLock.TryAcquire(context.Background(), "product:1", time.Second); err != nil || acquired {
		t.Fatalf("TryAcquire() while owner holds lock = acquired %t, error %v; want false, nil", acquired, err)
	}

	if released, err := redisLock.Release(context.Background(), lease); err != nil || !released {
		t.Fatalf("Release(owner) = released %t, error %v; want true, nil", released, err)
	}
	if _, acquired, err := redisLock.TryAcquire(context.Background(), "product:1", time.Second); err != nil || !acquired {
		t.Fatalf("TryAcquire() after Release() = acquired %t, error %v; want true, nil", acquired, err)
	}
}

func TestRedisLockExtendKeepsOwnerLeaseAlive(t *testing.T) {
	server, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer server.Close()

	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	redisLock := NewRedisLock(client, "lock:")
	ctx := context.Background()

	lease, acquired, err := redisLock.TryAcquire(ctx, "product:1", 50*time.Millisecond)
	if err != nil || !acquired {
		t.Fatalf("TryAcquire() = acquired %t, error %v; want true, nil", acquired, err)
	}
	server.FastForward(40 * time.Millisecond)
	if renewed, err := redisLock.Extend(ctx, lease, 50*time.Millisecond); err != nil || !renewed {
		t.Fatalf("Extend() = renewed %t, error %v; want true, nil", renewed, err)
	}

	server.FastForward(20 * time.Millisecond)
	if _, acquired, err := redisLock.TryAcquire(ctx, "product:1", time.Second); err != nil || acquired {
		t.Fatalf("TryAcquire() after original TTL = acquired %t, error %v; want false, nil", acquired, err)
	}
	server.FastForward(31 * time.Millisecond)
	if _, acquired, err := redisLock.TryAcquire(ctx, "product:1", time.Second); err != nil || !acquired {
		t.Fatalf("TryAcquire() after extended TTL = acquired %t, error %v; want true, nil", acquired, err)
	}
}
