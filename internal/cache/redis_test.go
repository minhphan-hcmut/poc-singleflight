package cache

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRedisCacheGetSet(t *testing.T) {
	server, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer server.Close()

	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	cache := NewRedisCache(client, "test:")

	if _, found, err := cache.Get(context.Background(), "product:1"); err != nil || found {
		t.Fatalf("Get() before Set() = found %t, error %v; want cache miss", found, err)
	}
	if err := cache.Set(context.Background(), "product:1", "product data", time.Minute); err != nil {
		t.Fatalf("Set() error = %v", err)
	}

	value, found, err := cache.Get(context.Background(), "product:1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if !found {
		t.Fatal("Get() found = false, want true")
	}
	if value != "product data" {
		t.Errorf("Get() = %q, want %q", value, "product data")
	}
}

func TestRedisCacheServesFreshThenStaleValue(t *testing.T) {
	server, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer server.Close()

	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	cache := NewRedisCache(client, "stale:")
	ctx := context.Background()

	if err := cache.SetWithStale(ctx, "product:1", "product data", time.Second, 2*time.Second); err != nil {
		t.Fatalf("SetWithStale() error = %v", err)
	}
	value, freshness, err := cache.GetWithStale(ctx, "product:1")
	if err != nil || freshness != Fresh || value != "product data" {
		t.Fatalf("GetWithStale() = %q, %v, %v; want fresh product data", value, freshness, err)
	}

	server.FastForward(time.Second + time.Millisecond)
	value, freshness, err = cache.GetWithStale(ctx, "product:1")
	if err != nil || freshness != Stale || value != "product data" {
		t.Fatalf("GetWithStale() after fresh TTL = %q, %v, %v; want stale product data", value, freshness, err)
	}

	server.FastForward(2 * time.Second)
	_, freshness, err = cache.GetWithStale(ctx, "product:1")
	if err != nil || freshness != Miss {
		t.Errorf("GetWithStale() after stale TTL = %v, %v; want miss", freshness, err)
	}
}
