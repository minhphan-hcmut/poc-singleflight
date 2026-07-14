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
| 2 | `golang.org/x/sync/singleflight` in one instance | 1 |
| 3 | Shared Redis cache + 100 local singleflight instances | up to about 100 |
| 4 | Redis distributed lock + 100 local singleflight instances | 1 |
| 5 | Resilient Redis loader: Stage 4 + SWR, renewal, limits, metrics | 1 |

```text
cache GET → cache miss → request coalescing → database GET → cache SET
```

`singleflight` and the custom keyed lock coordinate only inside one Go process.
Stage 3 deliberately models that boundary: every instance has its own
`singleflight.Group`, while Redis is shared. A simultaneous cold miss can still
create one DB query per active instance.

Stage 4 adds a Redis distributed lock. It uses `SET NX PX` with a random owner
token and atomic Lua compare-and-delete on release; an expired owner therefore
cannot delete a newer owner's lock. Lock losers retry the shared cache with a
bounded wait, and can acquire the lock after its TTL if the original owner
crashes.

## Run

Requirements: Go 1.24 or newer.

```bash
go test -race ./...
go run ./cmd/poc
```

The demo prints database call count, maximum database concurrency, request
failures, and elapsed time for every iteration.

## Run Stage 3 with Redis

Start a local Redis server with Docker Compose:

```bash
docker compose up -d redis
REDIS_ADDR=localhost:6379 go run ./cmd/poc
docker compose down
```

Without `REDIS_ADDR`, the demo runs Iterations 0–2 and explicitly skips Stages
3–5. Redis adapter and distributed-lock tests use an in-memory Redis server,
so they do not require Docker.

## Run Stage 5 integration tests against real Redis

The normal test suite uses `miniredis`. The following opt-in suite verifies
behavior that needs Redis's actual TTL clock: lease renewal during a slow
database query and recovery after a process holding the lock is killed.

```bash
docker compose up -d redis
REDIS_ADDR=localhost:6379 go test -race -tags=integration ./internal/loader
docker compose down
```

Stage 5 exposes OpenTelemetry metric instruments through an injected meter:
`cache_hits`, `cache_misses`, `cache_stale_served`,
`singleflight_shared_requests`, `distributed_lock_wait_ms`,
`distributed_lock_acquisition_failures`, `database_calls`, and
`request_duration_ms`. Configure your application's OpenTelemetry SDK/exporter
to derive p95/p99 from the request-duration histogram.

Read [REPORT.md](REPORT.md) for a detailed explanation of the architecture,
measurements, guarantees, limitations, and production follow-up work.

## Project layout

```text
cmd/poc/           runnable 1,000-request comparison
internal/cache/    cache contract, stale cache support, Redis and memory adapters
internal/storage/  storage contract and instrumented fake database
internal/lock/     custom local lock and token-checked renewable Redis lease
internal/loader/   stages 0–5, backpressure, and OpenTelemetry instrumentation
```

## Next project

After finishing this POC, follow the complete Vietnamese implementation plan for
a production-style flash-sale inventory and reservation service:

- [Flash Sale Inventory & Reservation plan](docs/flash-sale-plan/README.md)
