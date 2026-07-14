package loader

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

func TestSingleflightWithSharedRedisStillLoadsOncePerActiveInstance(t *testing.T) {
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
	sharedCache := cache.NewRedisCache(client, "stage3:")
	database := storage.NewFakeDatabase(value, 200*time.Millisecond)

	// Each loader has its own singleflight.Group, modelling separate processes.
	loaders := make([]*Singleflight, instances)
	for i := range loaders {
		loaders[i] = NewSingleflight(sharedCache, database, time.Minute)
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
	if stats.Calls <= 1 {
		t.Fatalf("database calls = %d, want more than 1 across multiple instances", stats.Calls)
	}
	if stats.Calls > instances {
		t.Errorf("database calls = %d, want at most %d (one leader per instance)", stats.Calls, instances)
	}
	if stats.MaxConcurrency <= 1 {
		t.Errorf("maximum database concurrency = %d, want more than 1", stats.MaxConcurrency)
	}

	beforeWarmRead := database.Stats().Calls
	freshInstance := NewSingleflight(sharedCache, database, time.Minute)
	if got, err := freshInstance.Load(context.Background(), key); err != nil || got != value {
		t.Fatalf("warm shared-cache Load() = %q, %v; want %q, nil", got, err, value)
	}
	if afterWarmRead := database.Stats().Calls; afterWarmRead != beforeWarmRead {
		t.Errorf("warm shared-cache database calls = %d, want unchanged at %d", afterWarmRead, beforeWarmRead)
	}
}
