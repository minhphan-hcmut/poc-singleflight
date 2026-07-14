package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/loader"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

type valueLoader interface {
	Load(ctx context.Context, key string) (string, error)
}

func main() {
	runColdBurst("Iteration 0: naive cache-aside", func(memoryCache *cache.MemoryCache, database *storage.FakeDatabase) valueLoader {
		return loader.NewNaive(memoryCache, database, time.Minute)
	})
	runColdBurst("Iteration 1: keyed local lock", func(memoryCache *cache.MemoryCache, database *storage.FakeDatabase) valueLoader {
		return loader.NewKeyedLock(memoryCache, database, time.Minute)
	})
	runColdBurst("Iteration 2: singleflight", func(memoryCache *cache.MemoryCache, database *storage.FakeDatabase) valueLoader {
		return loader.NewSingleflight(memoryCache, database, time.Minute)
	})
}

func runColdBurst(name string, newLoader func(*cache.MemoryCache, *storage.FakeDatabase) valueLoader) {
	const workers = 1000

	memoryCache := cache.NewMemoryCache()
	database := storage.NewFakeDatabase("product data", 100*time.Millisecond)
	valueLoader := newLoader(memoryCache, database)

	start := make(chan struct{})
	errors := make(chan error, workers)
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)

	for range workers {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			_, err := valueLoader.Load(context.Background(), "product:1")
			errors <- err
		}()
	}

	ready.Wait()
	startedAt := time.Now()
	close(start)
	done.Wait()
	close(errors)

	failedRequests := 0
	for err := range errors {
		if err != nil {
			failedRequests++
		}
	}

	stats := database.Stats()
	fmt.Printf("%s\n", name)
	fmt.Printf("requests: %d\n", workers)
	fmt.Printf("database calls: %d\n", stats.Calls)
	fmt.Printf("max database concurrency: %d\n", stats.MaxConcurrency)
	fmt.Printf("failed requests: %d\n", failedRequests)
	fmt.Printf("elapsed: %s\n\n", time.Since(startedAt).Round(time.Millisecond))
}
