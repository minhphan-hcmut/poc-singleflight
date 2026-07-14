// Package storage defines the database boundary used by the loader.
package storage

import "context"

// Store reads a value from the source of truth, such as a database.
type Store interface {
	Get(ctx context.Context, key string) (string, error)
}
