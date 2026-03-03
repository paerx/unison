![Unison Logo](./Component_1.png)

# Unison

`Unison` is a high-performance Go SDK for idempotent execution under concurrency. It ensures that the same key is executed only once at a time, lets followers share the result, and can optionally cache that result with TTL.

The design is inspired by concurrency-control and request-deduplication patterns commonly used in large-scale production systems at major tech companies.

## Why Unison

In real systems, the same operation can be triggered multiple times by:

- frontend retries
- timeout-driven retries
- duplicate task dispatch
- cache breakdown
- repeated third-party callback delivery

`Unison` helps reduce duplicate work by turning concurrent calls for the same key into a single execution path.

## Features

- Single execution per key under concurrency
- Shared result for concurrent callers
- Optional TTL result cache
- Waiter-side `context` cancellation without cancelling the real executor
- Background cleanup for expired cache entries
- Panic recovery in the execution path
- Optional success-only caching
- Sharded storage to reduce lock contention
- Generic typed API for better application ergonomics
- Lightweight runtime metrics

## Installation

```bash
go get github.com/paerx/unison
```

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/paerx/unison/idempotent"
)

func main() {
	mgr := idempotent.New(
		idempotent.WithTTL(2*time.Second),
		idempotent.WithCleanerInterval(time.Second),
		idempotent.WithOnlyCacheSuccess(true),
		idempotent.WithShards(32),
	)
	defer mgr.Close()

	result, err := idempotent.DoTyped[string](mgr, context.Background(), "user:123", func(ctx context.Context) (string, error) {
		time.Sleep(100 * time.Millisecond)
		return "ok", nil
	})

	fmt.Println(result, err)
}
```

## When To Use It

Typical fit:

- balance deduction requests with client-side duplicate submits
- repeated order creation attempts
- deduplicating expensive downstream API calls
- suppressing duplicate background jobs
- protecting hot keys during cache miss storms

Recommended key design:

- Use a business idempotency key such as `deduct:{requestID}`
- Do not use only `userID` unless your business rule is actually "only one operation per user at a time"

## API

### Create a manager

```go
mgr := idempotent.New(opts...)
```

Available options:

- `WithTTL(duration)` enables TTL result caching
- `WithCleanerInterval(duration)` sets the cleanup scan interval; `<= 0` disables background cleanup
- `WithMetrics(enabled)` enables or disables metrics collection
- `WithOnlyCacheSuccess(enabled)` caches only successful results
- `WithShards(count)` configures shard count; default is `32`

### Untyped API

```go
result, err := mgr.Do(ctx, key, fn)
```

Behavior:

- Returns cached data immediately if a non-expired entry exists
- Shares in-flight execution for the same key
- Lets waiting callers return early on `ctx.Done()`
- Keeps the real execution alive with `context.WithoutCancel(ctx)`
- Recovers panics from `fn` and returns them as errors

### Typed API

```go
result, err := idempotent.DoTyped[User](mgr, ctx, key, func(ctx context.Context) (User, error) {
	return loadUser(ctx), nil
})
```

Behavior:

- Wraps `Manager.Do` with type safety
- Avoids repetitive `any` assertions in business code
- Returns an error if the same key is reused across incompatible result types

### Utility methods

```go
mgr.Forget("user:123")
stats := mgr.Stats()
mgr.Close()
```

Metrics payload:

```go
type Stats struct {
	TotalCalls uint64
	SharedHits uint64
	CacheHits  uint64
	Executions uint64
}
```

## Example: Balance Deduction

For a balance deduction API, the right pattern is to use a request-level idempotency key:

```go
func (s *Service) DeductBalance(ctx context.Context, requestID string, userID int64, amount int64) (DeductResult, error) {
	key := "deduct:" + requestID

	return idempotent.DoTyped[DeductResult](s.unison, ctx, key, func(ctx context.Context) (DeductResult, error) {
		return s.repo.WithTx(ctx, func(txCtx context.Context) (DeductResult, error) {
			balance, err := s.repo.GetBalanceForUpdate(txCtx, userID)
			if err != nil {
				return DeductResult{}, err
			}
			if balance < amount {
				return DeductResult{}, ErrInsufficientBalance
			}

			newBalance := balance - amount
			if err := s.repo.UpdateBalance(txCtx, userID, newBalance); err != nil {
				return DeductResult{}, err
			}

			return DeductResult{
				UserID:     userID,
				Deducted:   amount,
				NewBalance: newBalance,
			}, nil
		})
	})
}
```

For financial operations, `Unison` should be one layer of protection, not the only layer. In production, pair it with:

- a database transaction
- a unique business request ID
- a unique constraint or idempotency record in storage

## Demo

Run the demo:

```bash
go run ./cmd/demo
```

Expected outcome:

- 5 concurrent goroutines hit the same key
- only 1 real execution runs
- the next request is served from TTL cache
- metrics show shared-hit and cache-hit behavior

Sample output:

```text
worker=4 result=profile-loaded-1 err=<nil>
worker=0 result=profile-loaded-1 err=<nil>
worker=1 result=profile-loaded-1 err=<nil>
worker=2 result=profile-loaded-1 err=<nil>
worker=3 result=profile-loaded-1 err=<nil>
cached result=profile-loaded-1 err=<nil> stats={TotalCalls:6 SharedHits:4 CacheHits:1 Executions:1}
```

## Testing

Run tests:

```bash
go test ./...
```

Run benchmarks:

```bash
go test ./idempotent -bench . -benchmem
```

Covered scenarios:

- concurrent request coalescing
- TTL hit and expiry behavior
- waiter-side context cancellation
- success-only cache policy
- panic recovery
- empty-key validation
- typed API cache behavior

## Design Notes

- `calls` and `cache` are placed into shards by key hash
- each shard has its own lock to reduce contention across unrelated keys
- cache expiry is stored as `UnixNano` to keep allocation overhead low
- expired entries are cleaned in bounded batches
- metrics use atomic counters for cheap snapshots

## Project Layout

```text
.
├── Component_1.png
├── README.md
├── cmd/demo
├── full.md
├── go.mod
└── idempotent
```
