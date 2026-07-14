package storage

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestFakeDatabaseRecordsConcurrentQueries(t *testing.T) {
	const workers = 50
	const expectedValue = "product:1"

	database := NewFakeDatabase(expectedValue, 25*time.Millisecond)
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

			got, err := database.Get(context.Background(), "product:1")
			if err != nil {
				t.Errorf("Get() error = %v", err)
				return
			}
			if got != expectedValue {
				t.Errorf("Get() = %q, want %q", got, expectedValue)
			}
		}()
	}

	ready.Wait()
	close(start)
	done.Wait()

	stats := database.Stats()
	if stats.Calls != workers {
		t.Errorf("database calls = %d, want %d", stats.Calls, workers)
	}
	if stats.CurrentConcurrency != 0 {
		t.Errorf("current concurrency = %d, want 0", stats.CurrentConcurrency)
	}
	if stats.MaxConcurrency <= 1 {
		t.Errorf("maximum concurrency = %d, want greater than 1", stats.MaxConcurrency)
	}
}
