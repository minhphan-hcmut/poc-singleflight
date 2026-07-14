# Cache Stampede and Singleflight POC

A small Go proof of concept for learning how to protect a database from a
cache stampede: many concurrent requests for the same missing cache key.

## What it demonstrates

The demo sends 1,000 concurrent requests for the same cold key and compares
three in-process strategies:

| Iteration | Strategy | Expected DB calls |
| --- | --- | ---: |
| 0 | Naive cache-aside | about 1,000 |
| 1 | Custom keyed local lock | 1 |
| 2 | `golang.org/x/sync/singleflight` | 1 |

```text
cache GET → cache miss → request coalescing → database GET → cache SET
```

`singleflight` and the custom keyed lock coordinate only inside one Go process.
With multiple service instances, a distributed coordination strategy or
key-based request routing is still needed to prevent one DB query per instance.

## Run

Requirements: Go 1.24 or newer.

```bash
go test -race ./...
go run ./cmd/poc
```

The demo prints database call count, maximum database concurrency, request
failures, and elapsed time for every iteration.

## Project layout

```text
cmd/poc/           runnable 1,000-request comparison
internal/cache/    cache contract and in-memory implementation
internal/storage/  storage contract and instrumented fake database
internal/lock/     custom per-key local lock
internal/loader/   naive, keyed-lock, and singleflight loaders
```

## Next experiment

Add a shared Redis cache and model multiple service instances. This exposes the
limit of process-local singleflight: concurrent cold misses can still create one
database load per active instance.
