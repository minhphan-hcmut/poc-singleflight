package loader

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/lock"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

func TestDistributedSingleflightAcrossInstancesCallsDatabaseOnce(t *testing.T) {
	const (
		instances = 10
		workers   = 100
		key       = "product:1"
		value     = "product data"
	)

	server, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer server.Close()

	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	sharedCache := cache.NewRedisCache(client, "stage4:cache:")
	distributedLock := lock.NewRedisLock(client, "stage4:lock:")
	database := storage.NewFakeDatabase(value, 100*time.Millisecond)

	loaders := make([]*DistributedSingleflight, instances)
	for i := range loaders {
		loaders[i] = NewDistributedSingleflight(
			sharedCache,
			database,
			distributedLock,
			time.Minute,
			500*time.Millisecond,
			time.Second,
			5*time.Millisecond,
		)
	}

	start := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)

	for i := range workers {
		loader := loaders[i%instances]
		go func() {
			defer done.Done()
			ready.Done()
			<-start

			got, err := loader.Load(context.Background(), key)
			if err != nil {
				t.Errorf("Load() error = %v", err)
				return
			}
			if got != value {
				t.Errorf("Load() = %q, want %q", got, value)
			}
		}()
	}

	ready.Wait()
	close(start)
	done.Wait()

	stats := database.Stats()
	if stats.Calls != 1 {
		t.Errorf("database calls = %d, want 1", stats.Calls)
	}
	if stats.MaxConcurrency != 1 {
		t.Errorf("maximum database concurrency = %d, want 1", stats.MaxConcurrency)
	}
	if stats.CurrentConcurrency != 0 {
		t.Errorf("current database concurrency = %d, want 0", stats.CurrentConcurrency)
	}
}

func TestDistributedSingleflightRecoversAfterLockExpires(t *testing.T) {
	server, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis: %v", err)
	}
	defer server.Close()

	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	sharedCache := cache.NewRedisCache(client, "recovery:cache:")
	distributedLock := lock.NewRedisLock(client, "recovery:lock:")

	// Simulate a crashed instance: it acquires the lock and never releases it.
	if _, acquired, err := distributedLock.TryAcquire(context.Background(), "product:1", 50*time.Millisecond); err != nil || !acquired {
		t.Fatalf("TryAcquire() = acquired %t, error %v; want true, nil", acquired, err)
	}
	// miniredis uses a controllable clock, so advance it explicitly to model
	// the real Redis TTL expiring after a crashed owner stops responding.
	server.FastForward(51 * time.Millisecond)

	database := storage.NewFakeDatabase("product data", 10*time.Millisecond)
	loader := NewDistributedSingleflight(
		sharedCache,
		database,
		distributedLock,
		time.Minute,
		50*time.Millisecond,
		time.Second,
		5*time.Millisecond,
	)

	got, err := loader.Load(context.Background(), "product:1")
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got != "product data" {
		t.Errorf("Load() = %q, want %q", got, "product data")
	}
	if stats := database.Stats(); stats.Calls != 1 {
		t.Errorf("database calls = %d, want 1 after lock expiry", stats.Calls)
	}
}
