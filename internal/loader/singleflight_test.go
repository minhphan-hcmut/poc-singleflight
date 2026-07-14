package loader

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

func TestSingleflightLoadColdCacheCallsDatabaseOnce(t *testing.T) {
	const (
		workers = 1000
		key     = "product:1"
		value   = "product data"
	)

	memoryCache := cache.NewMemoryCache()
	database := storage.NewFakeDatabase(value, 100*time.Millisecond)
	loader := NewSingleflight(memoryCache, database, time.Minute)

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

func TestSingleflightLoadAllowsDifferentKeysToLoadConcurrently(t *testing.T) {
	const value = "product data"

	memoryCache := cache.NewMemoryCache()
	database := storage.NewFakeDatabase(value, 100*time.Millisecond)
	loader := NewSingleflight(memoryCache, database, time.Minute)

	keys := []string{"product:1", "product:2"}
	start := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(len(keys))
	done.Add(len(keys))

	for _, key := range keys {
		key := key
		go func() {
			defer done.Done()
			ready.Done()
			<-start

			if _, err := loader.Load(context.Background(), key); err != nil {
				t.Errorf("Load(%q) error = %v", key, err)
			}
		}()
	}

	ready.Wait()
	close(start)
	done.Wait()

	stats := database.Stats()
	if stats.Calls != len(keys) {
		t.Errorf("database calls = %d, want %d", stats.Calls, len(keys))
	}
	if stats.MaxConcurrency <= 1 {
		t.Errorf("maximum database concurrency = %d, want greater than 1 for different keys", stats.MaxConcurrency)
	}
}
