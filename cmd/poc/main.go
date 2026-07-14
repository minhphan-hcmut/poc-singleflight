package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/loader"
	"github.com/minhphan-hcmut/poc-singleflight/internal/lock"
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

	redisAddress, configured := os.LookupEnv("REDIS_ADDR")
	if !configured {
		fmt.Println("Iteration 3 skipped: set REDIS_ADDR to run the shared Redis, multi-instance simulation.")
		return
	}
	if err := runSharedRedisBurst(redisAddress); err != nil {
		fmt.Fprintf(os.Stderr, "Iteration 3 failed: %v\n", err)
		os.Exit(1)
	}
	if err := runDistributedRedisBurst(redisAddress); err != nil {
		fmt.Fprintf(os.Stderr, "Iteration 4 failed: %v\n", err)
		os.Exit(1)
	}
	if err := runResilientRedisBurst(redisAddress); err != nil {
		fmt.Fprintf(os.Stderr, "Iteration 5 failed: %v\n", err)
		os.Exit(1)
	}
}

func runColdBurst(name string, newLoader func(*cache.MemoryCache, *storage.FakeDatabase) valueLoader) {
	const workers = 1000

	memoryCache := cache.NewMemoryCache()
	database := storage.NewFakeDatabase("product data", 100*time.Millisecond)
	selectedLoader := newLoader(memoryCache, database)
	result := runBurst(workers, func(int) valueLoader { return selectedLoader })

	stats := database.Stats()
	printResult(name, workers, stats, result)
}

func runSharedRedisBurst(address string) error {
	const (
		instances = 100
		workers   = 1000
		prefix    = "poc:stage3:"
		key       = "product:1"
	)

	client := redis.NewClient(&redis.Options{Addr: address})
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("connect to Redis at %q: %w", address, err)
	}
	if err := client.Del(ctx, prefix+key).Err(); err != nil {
		return fmt.Errorf("clear stage-3 cache key: %w", err)
	}

	sharedCache := cache.NewRedisCache(client, prefix)
	database := storage.NewFakeDatabase("product data", 100*time.Millisecond)
	loaders := make([]valueLoader, instances)
	for i := range loaders {
		// Every loader has an independent singleflight.Group, as separate
		// service instances would. Only Redis cache state is shared.
		loaders[i] = loader.NewSingleflight(sharedCache, database, time.Minute)
	}

	result := runBurst(workers, func(index int) valueLoader {
		return loaders[index%instances]
	})
	printResult("Iteration 3: shared Redis cache + 100 local singleflight instances", workers, database.Stats(), result)
	return nil
}

func runDistributedRedisBurst(address string) error {
	const (
		instances = 100
		workers   = 1000
		cacheKey  = "poc:stage4:cache:product:1"
	)

	client := redis.NewClient(&redis.Options{Addr: address})
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("connect to Redis at %q: %w", address, err)
	}
	if err := client.Del(ctx, cacheKey, "poc:stage4:lock:product:1").Err(); err != nil {
		return fmt.Errorf("clear stage-4 Redis keys: %w", err)
	}

	sharedCache := cache.NewRedisCache(client, "poc:stage4:cache:")
	distributedLock := lock.NewRedisLock(client, "poc:stage4:lock:")
	database := storage.NewFakeDatabase("product data", 100*time.Millisecond)
	loaders := make([]valueLoader, instances)
	for i := range loaders {
		loaders[i] = loader.NewDistributedSingleflight(
			sharedCache,
			database,
			distributedLock,
			time.Minute,
			500*time.Millisecond,
			2*time.Second,
			10*time.Millisecond,
		)
	}

	result := runBurst(workers, func(index int) valueLoader {
		return loaders[index%instances]
	})
	printResult("Iteration 4: Redis distributed lock + 100 local singleflight instances", workers, database.Stats(), result)
	return nil
}

func runResilientRedisBurst(address string) error {
	const (
		instances = 100
		workers   = 1000
		prefix    = "poc:stage5:"
		key       = "product:1"
	)

	client := redis.NewClient(&redis.Options{Addr: address})
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("connect to Redis at %q: %w", address, err)
	}
	if err := client.Del(ctx, prefix+"cache:"+key, prefix+"cache:"+key+":stale-window", prefix+"lock:"+key).Err(); err != nil {
		return fmt.Errorf("clear stage-5 Redis keys: %w", err)
	}

	sharedCache := cache.NewRedisCache(client, prefix+"cache:")
	distributedLock := lock.NewRedisLock(client, prefix+"lock:")
	database := storage.NewFakeDatabase("product data", 100*time.Millisecond)
	boundedDatabase, err := storage.NewBoundedStore(database, 20)
	if err != nil {
		return err
	}
	loaders := make([]valueLoader, instances)
	for i := range loaders {
		loaders[i], err = loader.NewResilient(sharedCache, boundedDatabase, distributedLock, loader.ResilientConfig{
			FreshTTL:                 time.Minute,
			StaleTTL:                 30 * time.Second,
			NegativeTTL:              10 * time.Second,
			TTLJitter:                0.1,
			LockTTL:                  500 * time.Millisecond,
			WaitTimeout:              2 * time.Second,
			RetryInterval:            10 * time.Millisecond,
			RequestTimeout:           time.Second,
			FillTimeout:              2 * time.Second,
			MaxConcurrentLoads:       20,
			MaxConcurrentLoadsPerKey: 1,
		})
		if err != nil {
			return fmt.Errorf("create stage-5 loader: %w", err)
		}
	}

	result := runBurst(workers, func(index int) valueLoader {
		return loaders[index%instances]
	})
	printResult("Iteration 5: resilient Redis cache (SWR, renewal, limits, metrics)", workers, database.Stats(), result)
	return nil
}

type burstResult struct {
	failedRequests int
	elapsed        time.Duration
}

func runBurst(workers int, loaderForRequest func(int) valueLoader) burstResult {
	start := make(chan struct{})
	errors := make(chan error, workers)
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)

	for i := range workers {
		loader := loaderForRequest(i)
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			_, err := loader.Load(context.Background(), "product:1")
			errors <- err
		}()
	}

	ready.Wait()
	startedAt := time.Now()
	close(start)
	done.Wait()
	close(errors)

	result := burstResult{elapsed: time.Since(startedAt).Round(time.Millisecond)}
	for err := range errors {
		if err != nil {
			result.failedRequests++
		}
	}
	return result
}

func printResult(name string, workers int, stats storage.Stats, result burstResult) {
	fmt.Printf("%s\n", name)
	fmt.Printf("requests: %d\n", workers)
	fmt.Printf("database calls: %d\n", stats.Calls)
	fmt.Printf("max database concurrency: %d\n", stats.MaxConcurrency)
	fmt.Printf("failed requests: %d\n", result.failedRequests)
	fmt.Printf("elapsed: %s\n\n", result.elapsed)
}
