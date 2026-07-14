package loader

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

func TestNaiveLoadColdCacheStampedesTheDatabase(t *testing.T) {
	const (
		workers = 1000
		key     = "product:1"
		value   = "product data"
	)

	memoryCache := cache.NewMemoryCache()
	database := storage.NewFakeDatabase(value, 100*time.Millisecond)
	loader := NewNaive(memoryCache, database, time.Minute)

	start := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)

	for range workers {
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
		t.Fatalf("database calls = %d, want more than 1 to prove the stampede", stats.Calls)
	}
	if stats.MaxConcurrency <= 1 {
		t.Fatalf("maximum database concurrency = %d, want more than 1", stats.MaxConcurrency)
	}
	if stats.CurrentConcurrency != 0 {
		t.Errorf("current database concurrency = %d, want 0", stats.CurrentConcurrency)
	}

	t.Logf("naive cold-cache burst: calls=%d max_concurrency=%d", stats.Calls, stats.MaxConcurrency)
}

func TestNaiveLoadWarmCacheAvoidsTheDatabase(t *testing.T) {
	const (
		key   = "product:1"
		value = "product data"
	)

	memoryCache := cache.NewMemoryCache()
	if err := memoryCache.Set(context.Background(), key, value, time.Minute); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	database := storage.NewFakeDatabase("database value", 100*time.Millisecond)
	loader := NewNaive(memoryCache, database, time.Minute)

	got, err := loader.Load(context.Background(), key)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got != value {
		t.Fatalf("Load() = %q, want %q", got, value)
	}
	if stats := database.Stats(); stats.Calls != 0 {
		t.Errorf("database calls = %d, want 0 for a cache hit", stats.Calls)
	}
}
