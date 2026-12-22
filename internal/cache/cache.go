// Package cache keeps in memory what the roles of a process read from the
// storage to run functions, for the invocations that follow: it implements
// the caches that internal/app/invocation declares (invocation.Cache). It
// also wraps the storage of the process, so that a change made through it
// makes the caches forget what the change touches (Store).
package cache

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Options bound a cache.
type Options struct {
	// Entries is how many values the cache keeps at most; the one used
	// longest ago goes first. Zero or less keeps none.
	Entries int
	// TTL is how long a value is trusted, from when its read began. Zero
	// trusts it until it is forgotten or pushed out.
	TTL time.Duration
	// Now tells the time; time.Now when nil.
	Now func() time.Time
}

// Cache is an invocation.Cache in memory. A nil *Cache keeps nothing.
type Cache[K comparable, V any] struct {
	opts Options

	mu sync.Mutex
	// forgets counts the calls of Forget. A read that began before one is
	// not kept: it may have found what Forget was to remove.
	forgets uint64
	entries map[K]*list.Element
	// order holds the entries, the one used last at the front.
	order *list.List
	// hits and misses count the loads that found a value and those that
	// read one (see Lookups).
	hits, misses atomic.Uint64
}

type entry[K comparable, V any] struct {
	key   K
	value V
	read  time.Time
}

// New returns an empty cache.
func New[K comparable, V any](opts Options) *Cache[K, V] {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Cache[K, V]{opts: opts, entries: map[K]*list.Element{}, order: list.New()}
}

// Load returns the value kept for key, or the one read returns, which it
// keeps unless read failed or Forget was called while read ran.
func (c *Cache[K, V]) Load(ctx context.Context, key K, read func(context.Context) (V, error)) (V, error) {
	if c == nil || c.opts.Entries <= 0 {
		return read(ctx)
	}
	value, found, forgets := c.get(key)
	if found {
		c.hits.Add(1)
		return value, nil
	}
	c.misses.Add(1)
	began := c.opts.Now()
	value, err := read(ctx)
	if err != nil {
		return value, err
	}
	c.put(key, value, began, forgets)
	return value, nil
}

// get returns the value kept for key, if it is still trusted, and the count
// of the calls of Forget so far.
func (c *Cache[K, V]) get(key K) (value V, found bool, forgets uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[key]; ok {
		e := el.Value.(*entry[K, V])
		if c.opts.TTL <= 0 || c.opts.Now().Sub(e.read) < c.opts.TTL {
			c.order.MoveToFront(el)
			return e.value, true, c.forgets
		}
		c.order.Remove(el)
		delete(c.entries, key)
	}
	return value, false, c.forgets
}

// put keeps value for key, read at began, unless Forget was called since
// forgets were counted, and pushes out what no longer fits.
func (c *Cache[K, V]) put(key K, value V, began time.Time, forgets uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.forgets != forgets {
		return
	}
	if el, ok := c.entries[key]; ok {
		e := el.Value.(*entry[K, V])
		e.value, e.read = value, began
		c.order.MoveToFront(el)
		return
	}
	c.entries[key] = c.order.PushFront(&entry[K, V]{key: key, value: value, read: began})
	for c.order.Len() > c.opts.Entries {
		oldest := c.order.Back()
		c.order.Remove(oldest)
		delete(c.entries, oldest.Value.(*entry[K, V]).key)
	}
}

// Forget removes the values whose keys match, and keeps none of the reads
// under way.
func (c *Cache[K, V]) Forget(match func(K) bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgets++
	for key, el := range c.entries {
		if match(key) {
			c.order.Remove(el)
			delete(c.entries, key)
		}
	}
}

// Lookups returns how many loads found a value the cache trusted, and how
// many read one: a value it did not have or no longer trusted, whether the
// read succeeded or not. A cache that keeps nothing counts nothing.
func (c *Cache[K, V]) Lookups() (hits, misses uint64) {
	if c == nil {
		return 0, 0
	}
	return c.hits.Load(), c.misses.Load()
}

// Len returns how many values the cache keeps.
func (c *Cache[K, V]) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
