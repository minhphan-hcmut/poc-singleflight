// Package storage defines the database boundary used by the loader.
package storage

import (
	"context"
	"errors"
)

// ErrNotFound is returned by Store when a key is known not to exist. Loaders
// can cache this result briefly to prevent repeated database reads for it.
var ErrNotFound = errors.New("storage value not found")

// Store reads a value from the source of truth, such as a database.
type Store interface {
	Get(ctx context.Context, key string) (string, error)
}
