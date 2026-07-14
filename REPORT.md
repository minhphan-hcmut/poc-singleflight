# Cache Stampede POC Report

## Objective

This repository demonstrates how a cache miss can create a cache stampede: a
large concurrent burst requests the same key, all callers see a miss, and all
callers query the database. The POC starts with 1,000 requests for one key and
adds coordination in small, measurable stages.

The fake database deliberately records three metrics:

- total database calls;
- current and maximum concurrent database calls;
- a configurable query delay, used to make concurrent misses overlap.

Every stage preserves the same cache-aside model:

```text
cache GET → on miss load source of truth → cache SET → return value
```

## Implemented stages

| Stage | Scope of coordination | Cold same-key result |
| --- | --- | --- |
| 0 | None | about 1,000 DB calls |
| 1 | One process, custom keyed lock | 1 DB call |
| 2 | One process, `singleflight` | 1 DB call |
| 3 | Redis cache shared; `singleflight` remains local | up to one DB call per active instance |
| 4 | Redis cache plus Redis distributed lock | 1 DB call across the cluster |
| 5 | Stage 4 plus cache resilience and observability | 1 DB call across the cluster |

### Stage 0 — naive cache-aside

`loader.Naive` reads the cache and immediately falls through to storage on a
miss. With the 100 ms fake database, all 1,000 calls can run in parallel. A
local demonstration measured 1,000 database calls and maximum concurrency
1,000 in roughly 100 ms.

This short elapsed time is a property of the fake database allowing unlimited
parallelism. A real database would normally queue, exhaust its connection pool,
increase latency, or fail under this load.

### Stage 1 — custom keyed local lock

`lock.Keyed` creates a lock per key, rather than one global lock. The loader:

1. checks cache;
2. acquires the key lock after a miss;
3. checks cache again;
4. only the lock owner calls storage and writes cache.

The second cache read is essential. Without it, callers would queue on the lock
but each caller would still execute a database query after acquiring it.

The benchmark result was one database call and maximum database concurrency one
for 1,000 local callers. Different keys have a dedicated test proving they can
load concurrently.

### Stage 2 — local singleflight

`loader.Singleflight` uses `golang.org/x/sync/singleflight`. It solves the same
local duplicate-load problem as the custom lock, but exposes the right
abstraction: one leader runs the load function and all followers receive its
value or error directly.

This removes custom key-lock bookkeeping and avoids each waiter taking a lock
only to read cache again. Its boundary remains one Go process.

### Stage 3 — shared Redis cache and multiple instances

`cache.RedisCache` implements the existing cache interface using
`github.com/redis/go-redis/v9`. A test uses `miniredis` to model ten distinct
service instances: each has a separate `singleflight.Group`, but every instance
uses the same Redis cache and fake database.

The test proves two facts:

1. During a simultaneous cold miss, the system makes more than one DB call but
   never more than one per active instance.
2. Once an instance populates Redis, a newly created instance receives a warm
   cache hit without another database call.

This stage exposes why local singleflight does not solve a cluster-wide cold
miss.

### Stage 4 — Redis distributed lock

`lock.RedisLock` is the cross-instance coordination primitive. It acquires a
lock by atomically setting a unique random token only when the lock key is
absent:

```text
SET lock:key random-owner-token NX PX lock-TTL
```

Release uses an atomic Lua compare-and-delete operation:

```text
if GET(lock:key) == owner-token then DEL(lock:key)
```

That ownership check is critical. If instance A's lease expires, instance B
gets a new lease, and A later finishes, A must not delete B's lock.

`loader.DistributedSingleflight` combines two layers:

```text
request
  → local singleflight group
  → Redis cache recheck
  → try Redis distributed lock
      → owner: recheck cache → DB → Redis SET → token-checked release
      → loser: retry Redis cache and lock until a bounded timeout
```

The retry is intentional. A loser that only waits for cache would fail after a
crashed lock holder; retrying acquisition after TTL lets one instance recover
and populate cache.

Tests verify:

- 100 requests across ten simulated instances result in exactly one DB call;
- a non-owner cannot release another owner's lock;
- a lock holder that never releases is recovered after TTL, then another
  instance becomes owner and performs exactly one DB load. The test advances
  `miniredis`'s controllable clock explicitly to model the expiry.

### Stage 5 — resilient cache fill

`loader.Resilient` is the production-oriented successor to Stage 4. It keeps
the previous stages intact for comparison and adds the following hardening.

1. **Randomized TTL jitter.** Positive and negative fresh TTLs are varied by
   the configured percentage (10% in the demo), spreading simultaneous expiry
   across keys instead of creating an expiry cliff.
2. **Negative caching.** A store returns `storage.ErrNotFound` for a known
   absent key. Stage 5 stores that result for the shorter `NegativeTTL`, so a
   repeated request returns the same error without a new database call. The
   cache payload explicitly records whether the value exists, so an empty
   string remains a valid value.
3. **Stale-while-revalidate (SWR).** A cache item has a fresh and stale
   lifetime. Within the stale window, callers receive the old value immediately
   and a background local-singleflight task competes for the distributed lock.
   Only its cluster-wide lock owner refreshes storage; a concurrent stale
   caller never waits for that database query.
4. **Renewable lease.** The owner compares its token and extends the Redis TTL
   every one-third of the lock duration. This prevents normal slow reads from
   losing their lease mid-query. Release remains token-checked and uses a
   context independent of the request context.
5. **Backpressure and time bounds.** A `loadLimiter` can cap concurrent
   cache-fill database loads globally and per key in one instance.
   `storage.BoundedStore` separately protects the database connection-pool
   boundary. Request callers have a `RequestTimeout`, while the shared fill
   has its own `FillTimeout`; one disconnected caller therefore does not cancel
   a useful shared fill.
6. **OpenTelemetry metrics.** The loader records cache hit/miss/stale counts,
   shared requests, distributed-lock wait duration and acquisition failures,
   database calls, and request duration. The application supplies an OTel
   meter/exporter; p95/p99 are calculated by that metrics backend from
   `request_duration_ms`, not in process.

The unit/race suite covers negative caching, non-blocking stale responses,
local database limits, Redis unavailability (fail closed), and an extend call
while a fake database is slower than the original lock TTL. A tagged
integration suite runs the two timing-sensitive cases against real Redis:

- one cache fill takes longer than the initial TTL and a second instance still
  produces one database query because the lease was renewed;
- a helper process acquires a lock and is force-killed; after its real Redis TTL
  expires, another instance loads and writes the cache.

## Verification

Run all unit and race tests:

```bash
go test -race ./...
```

Run the in-process comparison:

```bash
go run ./cmd/poc
```

Run Redis stages against a local Redis server:

```bash
docker compose up -d redis
REDIS_ADDR=localhost:6379 go run ./cmd/poc
docker compose down
```

Run the real-Redis integration suite:

```bash
docker compose up -d redis
REDIS_ADDR=localhost:6379 go test -race -tags=integration ./internal/loader
docker compose down
```

## Current guarantees and limits

Stage 5 covers the recommended hardening, but these operational constraints
remain important:

- Renewal lowers duplicate-fill risk; it cannot make a partitioned Redis lease
  a general distributed transaction. Use fencing tokens, idempotency, or
  database transactions for writes.
- Local load limits apply inside one service instance. Set database-side pool
  limits as the final guardrail and use a cluster-wide admission-control system
  if a global cap is required.
- Redis errors fail closed in Stage 5. Choosing fail-open is a product decision
  that trades availability for temporary database-stampede risk.
- SWR intentionally serves stale data only for the bounded stale window. Do not
  use it for data that must be immediately consistent.
