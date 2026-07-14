package storage

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestBoundedStoreLimitsDatabaseConcurrency(t *testing.T) {
	database := NewFakeDatabase("product data", 30*time.Millisecond)
	bounded, err := NewBoundedStore(database, 1)
	if err != nil {
		t.Fatalf("NewBoundedStore() error = %v", err)
	}

	var wait sync.WaitGroup
	for range 4 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if _, err := bounded.Get(context.Background(), "product:1"); err != nil {
				t.Errorf("Get() error = %v", err)
			}
		}()
	}
	wait.Wait()

	if stats := database.Stats(); stats.MaxConcurrency != 1 {
		t.Errorf("maximum database concurrency = %d, want 1", stats.MaxConcurrency)
	}
}

func TestBoundedStoreHonorsWaitingCallerTimeout(t *testing.T) {
	database := NewFakeDatabase("product data", 100*time.Millisecond)
	bounded, err := NewBoundedStore(database, 1)
	if err != nil {
		t.Fatalf("NewBoundedStore() error = %v", err)
	}

	started := make(chan struct{})
	go func() {
		close(started)
		_, _ = bounded.Get(context.Background(), "product:1")
	}()
	<-started
	// Give the first goroutine a short chance to take the only database slot.
	time.Sleep(5 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := bounded.Get(ctx, "product:2"); err != context.DeadlineExceeded {
		t.Errorf("Get() error = %v, want context deadline exceeded", err)
	}
}
