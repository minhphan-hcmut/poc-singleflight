//go:build integration

package loader

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/minhphan-hcmut/poc-singleflight/internal/cache"
	"github.com/minhphan-hcmut/poc-singleflight/internal/lock"
	"github.com/minhphan-hcmut/poc-singleflight/internal/storage"
)

// TestIntegrationLockHolderProcess is launched as a helper process by the
// parent test. It deliberately never releases the lease, so killing this
// process models an instance crash rather than merely skipping Release().
func TestIntegrationLockHolderProcess(t *testing.T) {
	if os.Getenv("POC_LOCK_HOLDER") != "1" {
		return
	}
	address := requireIntegrationRedis(t)
	client := redis.NewClient(&redis.Options{Addr: address})
	defer client.Close()
	redisLock := lock.NewRedisLock(client, "integration:crash:lock:")
	if _, acquired, err := redisLock.TryAcquire(context.Background(), "product:1", 300*time.Millisecond); err != nil || !acquired {
		t.Fatalf("helper TryAcquire() = acquired %t, error %v; want true, nil", acquired, err)
	}
	fmt.Println("lock-acquired")
	select {}
}

func TestIntegrationSlowDatabaseLeaseRenewal(t *testing.T) {
	address := requireIntegrationRedis(t)
	client := redis.NewClient(&redis.Options{Addr: address})
	defer client.Close()
	clearIntegrationKeys(t, client, "integration:slow:")

	sharedCache := cache.NewRedisCache(client, "integration:slow:cache:")
	redisLock := lock.NewRedisLock(client, "integration:slow:lock:")
	database := storage.NewFakeDatabase("product data", 200*time.Millisecond)
	config := integrationConfig()
	config.LockTTL = 40 * time.Millisecond
	config.RetryInterval = 5 * time.Millisecond

	first, err := NewResilient(sharedCache, database, redisLock, config)
	if err != nil {
		t.Fatalf("NewResilient(first) error = %v", err)
	}
	second, err := NewResilient(sharedCache, database, redisLock, config)
	if err != nil {
		t.Fatalf("NewResilient(second) error = %v", err)
	}

	firstDone := make(chan error, 1)
	go func() {
		_, err := first.Load(context.Background(), "product:1")
		firstDone <- err
	}()
	waitFor(t, time.Second, func() bool { return database.Stats().Calls == 1 })
	time.Sleep(80 * time.Millisecond) // deliberately past the original 40ms TTL
	if got, err := second.Load(context.Background(), "product:1"); err != nil || got != "product data" {
		t.Fatalf("second Load() = %q, %v; want product data, nil", got, err)
	}
	if err := <-firstDone; err != nil {
		t.Fatalf("first Load() error = %v", err)
	}
	if stats := database.Stats(); stats.Calls != 1 {
		t.Errorf("database calls = %d, want 1 after a query longer than original lock TTL", stats.Calls)
	}
}

func TestIntegrationRecoversAfterLockHolderProcessIsKilled(t *testing.T) {
	address := requireIntegrationRedis(t)
	client := redis.NewClient(&redis.Options{Addr: address})
	defer client.Close()
	clearIntegrationKeys(t, client, "integration:crash:")

	command := exec.Command(os.Args[0], "-test.run=^TestIntegrationLockHolderProcess$")
	command.Env = append(os.Environ(), "POC_LOCK_HOLDER=1", "REDIS_ADDR="+address)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatalf("create helper stdout pipe: %v", err)
	}
	if err := command.Start(); err != nil {
		t.Fatalf("start lock-holder helper: %v", err)
	}
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() || strings.TrimSpace(scanner.Text()) != "lock-acquired" {
		_ = command.Process.Kill()
		_ = command.Wait()
		t.Fatalf("helper did not acquire lock: %v", scanner.Err())
	}
	if err := command.Process.Kill(); err != nil {
		t.Fatalf("kill lock-holder helper: %v", err)
	}
	_ = command.Wait()

	sharedCache := cache.NewRedisCache(client, "integration:crash:cache:")
	redisLock := lock.NewRedisLock(client, "integration:crash:lock:")
	database := storage.NewFakeDatabase("product data", 10*time.Millisecond)
	loader, err := NewResilient(sharedCache, database, redisLock, integrationConfig())
	if err != nil {
		t.Fatalf("NewResilient() error = %v", err)
	}
	if got, err := loader.Load(context.Background(), "product:1"); err != nil || got != "product data" {
		t.Fatalf("Load() after terminated owner = %q, %v; want product data, nil", got, err)
	}
	if stats := database.Stats(); stats.Calls != 1 {
		t.Errorf("database calls = %d, want 1 after dead lock holder's TTL expired", stats.Calls)
	}
}

func requireIntegrationRedis(t *testing.T) string {
	t.Helper()
	address := os.Getenv("REDIS_ADDR")
	if address == "" {
		t.Skip("set REDIS_ADDR and run with -tags=integration to use a real Redis server")
	}
	return address
}

func clearIntegrationKeys(t *testing.T, client *redis.Client, prefix string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.Del(ctx, prefix+"cache:product:1", prefix+"cache:product:1:stale-window", prefix+"lock:product:1").Err(); err != nil {
		t.Fatalf("clear integration keys: %v", err)
	}
}

func integrationConfig() ResilientConfig {
	return ResilientConfig{
		FreshTTL:      time.Minute,
		StaleTTL:      time.Minute,
		NegativeTTL:   time.Minute,
		TTLJitter:     0.1,
		LockTTL:       300 * time.Millisecond,
		WaitTimeout:   2 * time.Second,
		RetryInterval: 10 * time.Millisecond,
		FillTimeout:   2 * time.Second,
	}
}
