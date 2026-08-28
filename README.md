# distributed-lock-service

Redis-backed distributed mutex in Go. Uses `SET NX PX` for atomic acquisition and a Lua CAS script for safe release — only the lock owner can release it, preventing accidental release of another process's lock after TTL expiry.

## Features

- **Atomic acquire** — `SET key token NX PX ttl` in a single round trip
- **Safe release** — Lua script checks token before `DEL`; returns `ErrNotOwner` if expired or stolen
- **TTL extend** — Lua script refreshes expiry without releasing; useful for long critical sections
- **Retry acquire** — `TryAcquire` polls with configurable interval until success or context deadline

## Usage

```go
c := lock.NewClient(redisClient)

// Non-blocking acquire
l, err := c.Acquire(ctx, "payment:order-42", 30*time.Second)
if errors.Is(err, lock.ErrNotAcquired) {
    return ErrAlreadyProcessing
}
defer l.Release(ctx)

// Blocking acquire with retry
l, err := c.TryAcquire(ctx, "resource-key", 30*time.Second, 100*time.Millisecond)
```

## Tech Stack

- Go 1.24
- go-redis/v9
- miniredis/v2 (tests)
