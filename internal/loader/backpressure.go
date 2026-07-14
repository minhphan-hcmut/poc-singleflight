package loader

import (
	"context"
	"fmt"
	"sync"
)

// loadLimiter applies local backpressure before a cache-fill owner reaches
// storage. It has both a global limit and a per-key limit; either limit can be
// disabled by setting it to zero.
type loadLimiter struct {
	global chan struct{}
	perKey int

	mu   sync.Mutex
	keys map[string]*keySlot
}

type keySlot struct {
	slots chan struct{}
	refs  int
}

func newLoadLimiter(global, perKey int) (*loadLimiter, error) {
	if global < 0 || perKey < 0 {
		return nil, fmt.Errorf("load limits cannot be negative")
	}

	l := &loadLimiter{perKey: perKey}
	if global > 0 {
		l.global = make(chan struct{}, global)
	}
	if perKey > 0 {
		l.keys = make(map[string]*keySlot)
	}
	return l, nil
}

func (l *loadLimiter) Acquire(ctx context.Context, key string) (func(), error) {
	if l.global != nil {
		select {
		case l.global <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	slot := l.referenceKey(key)
	if slot != nil {
		select {
		case slot.slots <- struct{}{}:
		case <-ctx.Done():
			l.releaseKey(key, slot)
			if l.global != nil {
				<-l.global
			}
			return nil, ctx.Err()
		}
	}

	return func() {
		if slot != nil {
			<-slot.slots
			l.releaseKey(key, slot)
		}
		if l.global != nil {
			<-l.global
		}
	}, nil
}

func (l *loadLimiter) referenceKey(key string) *keySlot {
	if l.perKey == 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	slot := l.keys[key]
	if slot == nil {
		slot = &keySlot{slots: make(chan struct{}, l.perKey)}
		l.keys[key] = slot
	}
	slot.refs++
	return slot
}

func (l *loadLimiter) releaseKey(key string, slot *keySlot) {
	l.mu.Lock()
	defer l.mu.Unlock()
	slot.refs--
	if slot.refs == 0 {
		delete(l.keys, key)
	}
}
