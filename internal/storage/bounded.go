package storage

import (
	"context"
	"fmt"
)

// BoundedStore limits in-process concurrent database calls. A real database
// should also enforce its own connection-pool limit; this wrapper adds a
// caller-visible backpressure boundary before that pool is exhausted.
type BoundedStore struct {
	store Store
	slots chan struct{}
}

func NewBoundedStore(store Store, maxConcurrent int) (*BoundedStore, error) {
	if maxConcurrent <= 0 {
		return nil, fmt.Errorf("max concurrent database calls must be positive, got %d", maxConcurrent)
	}
	return &BoundedStore{store: store, slots: make(chan struct{}, maxConcurrent)}, nil
}

func (s *BoundedStore) Get(ctx context.Context, key string) (string, error) {
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	return s.store.Get(ctx, key)
}
