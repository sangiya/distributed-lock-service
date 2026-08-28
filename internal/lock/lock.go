// Package lock implements a Redis-backed distributed mutex using SET NX PX
// with a random token for safe release (prevents releasing another owner's lock).
package lock

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrNotAcquired is returned when the lock cannot be obtained.
var ErrNotAcquired = errors.New("lock not acquired")

// ErrNotOwner is returned when Release is called by a non-owner.
var ErrNotOwner = errors.New("lock release failed: not owner or lock expired")

// releaseScript atomically checks ownership and deletes the key.
// Returns 1 on success, 0 if the token didn't match.
var releaseScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
`)

// Lock represents a held distributed lock.
type Lock struct {
	client redis.Scripter
	key    string
	token  string
	ttl    time.Duration
}

// Client wraps a Redis client and creates locks.
type Client struct {
	redis redis.Cmdable
}

// NewClient creates a lock Client backed by the given Redis connection.
func NewClient(r redis.Cmdable) *Client {
	return &Client{redis: r}
}

// Acquire attempts to obtain an exclusive lock on key for the given TTL.
// Returns ErrNotAcquired if the key is already held.
func (c *Client) Acquire(ctx context.Context, key string, ttl time.Duration) (*Lock, error) {
	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	ok, err := c.redis.SetNX(ctx, key, token, ttl).Result()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrNotAcquired
	}
	return &Lock{client: c.redis, key: key, token: token, ttl: ttl}, nil
}

// TryAcquire retries acquiring the lock until ctx is done or the lock is obtained.
func (c *Client) TryAcquire(ctx context.Context, key string, ttl, retryInterval time.Duration) (*Lock, error) {
	for {
		l, err := c.Acquire(ctx, key, ttl)
		if err == nil {
			return l, nil
		}
		if !errors.Is(err, ErrNotAcquired) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(retryInterval):
		}
	}
}

// Release removes the lock only if this client still owns it.
func (l *Lock) Release(ctx context.Context) error {
	res, err := releaseScript.Run(ctx, l.client, []string{l.key}, l.token).Int()
	if err != nil {
		return err
	}
	if res == 0 {
		return ErrNotOwner
	}
	return nil
}

// Extend refreshes the TTL if this client still owns the lock.
var extendScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("pexpire", KEYS[1], ARGV[2])
else
    return 0
end
`)

// Extend refreshes the lock TTL. Returns ErrNotOwner if ownership was lost.
func (l *Lock) Extend(ctx context.Context) error {
	ms := l.ttl.Milliseconds()
	res, err := extendScript.Run(ctx, l.client, []string{l.key}, l.token, ms).Int()
	if err != nil {
		return err
	}
	if res == 0 {
		return ErrNotOwner
	}
	return nil
}

func randomToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
