package storage

import (
	"context"
	"sync"
	"time"
)

// Stats is a consistent snapshot of fake database activity.
type Stats struct {
	Calls              int
	CurrentConcurrency int
	MaxConcurrency     int
}

// FakeDatabase simulates a slow database and records the load it receives.
// It is the measurement instrument for the cache-stampede experiment.
type FakeDatabase struct {
	mu sync.Mutex

	delay time.Duration
	value string

	calls              int
	currentConcurrency int
	maxConcurrency     int
}

func NewFakeDatabase(value string, delay time.Duration) *FakeDatabase {
	return &FakeDatabase{value: value, delay: delay}
}

func (d *FakeDatabase) Get(ctx context.Context, key string) (string, error) {
	d.recordStart()
	defer d.recordFinish()

	timer := time.NewTimer(d.delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-timer.C:
		return d.value, nil
	}
}

func (d *FakeDatabase) recordStart() {
	d.mu.Lock()
	d.calls++
	d.currentConcurrency++
	if d.currentConcurrency > d.maxConcurrency {
		d.maxConcurrency = d.currentConcurrency
	}
	d.mu.Unlock()
}

func (d *FakeDatabase) recordFinish() {
	d.mu.Lock()
	d.currentConcurrency--
	d.mu.Unlock()
}

func (d *FakeDatabase) Stats() Stats {
	d.mu.Lock()
	defer d.mu.Unlock()

	return Stats{
		Calls:              d.calls,
		CurrentConcurrency: d.currentConcurrency,
		MaxConcurrency:     d.maxConcurrency,
	}
}
