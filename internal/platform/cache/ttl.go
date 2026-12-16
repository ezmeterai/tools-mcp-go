package cache

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

type entry[T any] struct {
	value     T
	expiresAt time.Time
}

// TTLCache is a thread-safe in-memory cache with per-entry TTL and singleflight deduplication.
type TTLCache[T any] struct {
	mu    sync.RWMutex
	items map[string]entry[T]
	sf    singleflight.Group
	nowFn func() time.Time
}

// NewTTLCache creates an empty TTLCache.
func NewTTLCache[T any]() *TTLCache[T] {
	return &TTLCache[T]{
		items: make(map[string]entry[T]),
		nowFn: time.Now,
	}
}

// Get retrieves a cached value if present and unexpired.
func (c *TTLCache[T]) Get(key string) (T, bool) {
	c.mu.RLock()
	item, ok := c.items[key]
	c.mu.RUnlock()
	if !ok {
		var zero T
		return zero, false
	}
	if !item.expiresAt.IsZero() && c.nowFn().After(item.expiresAt) {
		c.Delete(key)
		var zero T
		return zero, false
	}
	return item.value, true
}

// Set stores a value in cache for the given TTL.
func (c *TTLCache[T]) Set(key string, value T, ttl time.Duration) {
	var exp time.Time
	if ttl > 0 {
		exp = c.nowFn().Add(ttl)
	}
	c.mu.Lock()
	c.items[key] = entry[T]{value: value, expiresAt: exp}
	c.mu.Unlock()
}

// Delete removes a key from the cache.
func (c *TTLCache[T]) Delete(key string) {
	c.mu.Lock()
	delete(c.items, key)
	c.mu.Unlock()
}

// GetOrLoad returns a cached value or invokes loader deduplicated by key via singleflight.
func (c *TTLCache[T]) GetOrLoad(
	ctx context.Context,
	key string,
	ttl time.Duration,
	loader func(context.Context) (T, error),
) (T, error) {
	if val, ok := c.Get(key); ok {
		return val, nil
	}

	res, err, _ := c.sf.Do(key, func() (any, error) {
		if val, ok := c.Get(key); ok {
			return val, nil
		}
		val, err := loader(ctx)
		if err != nil {
			return nil, err
		}
		c.Set(key, val, ttl)
		return val, nil
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return res.(T), nil
}
