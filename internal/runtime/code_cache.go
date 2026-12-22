package runtime

import (
	"container/list"
	"sync"
)

// DefaultCodeCacheBytes is how much memory the code a CodeCache keeps may
// take when the program that builds it does not say: 128 MiB.
const DefaultCodeCacheBytes = 128 << 20

// CodeCache keeps what the runtimes compiled from the code of functions, so
// that the code of a function is compiled once and not at every invocation.
// An entry is named by what it was compiled from: the runtime, the kind of
// code and the digest of its content, so that it never goes stale. The cache
// holds code up to a number of bytes of memory, which each runtime estimates
// from the size of the code it compiled; past that, the entry used longest
// ago goes first.
//
// What it holds is code, never the state of an invocation: every invocation
// runs the code in a runtime and an instance of its own.
//
// A program builds one and gives it to its runtimes (Wiring.Code). It is
// safe for concurrent use.
type CodeCache struct {
	mu       sync.Mutex
	maxBytes int64
	bytes    int64
	// order has the entries, the one used last first.
	order   list.List
	entries map[string]*list.Element
	// hits and misses count the lookups (see CodeCacheStats).
	hits, misses uint64
}

// codeEntry is what a CodeCache keeps under a key.
type codeEntry struct {
	key   string
	value any
	bytes int64
	// release, when not nil, lets go of what value holds outside the Go
	// heap once the cache let go of it.
	release func()
}

// NewCodeCache returns a cache of up to maxBytes of compiled code. Zero or
// less keeps nothing, so that every invocation compiles its code.
func NewCodeCache(maxBytes int64) *CodeCache {
	return &CodeCache{maxBytes: maxBytes}
}

// Get returns what the cache holds under key, and whether it holds anything.
func (c *CodeCache) Get(key string) (any, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	element, ok := c.entries[key]
	if !ok {
		c.misses++
		return nil, false
	}
	c.hits++
	c.order.MoveToFront(element)
	return element.Value.(*codeEntry).value, true
}

// Put keeps value, compiled code that takes about size bytes of memory,
// under key, and lets go of the entries used longest ago that no longer fit. release, when not
// nil, is called once the cache lets go of value: when it is evicted, or at
// once when the cache does not take it, because it is larger than the whole
// cache or because key is held already. Put reports whether it kept value.
func (c *CodeCache) Put(key string, value any, size int64, release func()) bool {
	evicted, kept := c.put(&codeEntry{key: key, value: value, bytes: max(size, 0), release: release})
	for _, entry := range evicted {
		if entry.release != nil {
			entry.release()
		}
	}
	return kept
}

// put adds entry and returns what the cache let go of, which put releases
// outside the lock.
func (c *CodeCache) put(entry *codeEntry) (evicted []*codeEntry, kept bool) {
	if c == nil || c.maxBytes <= 0 || entry.bytes > c.maxBytes {
		return []*codeEntry{entry}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if element, ok := c.entries[entry.key]; ok {
		// Two invocations compiled the same code at once. The first one
		// stays: invocations may be running it.
		c.order.MoveToFront(element)
		return []*codeEntry{entry}, false
	}
	if c.entries == nil {
		c.entries = map[string]*list.Element{}
	}
	c.entries[entry.key] = c.order.PushFront(entry)
	c.bytes += entry.bytes
	for c.bytes > c.maxBytes {
		oldest := c.order.Back()
		gone := c.order.Remove(oldest).(*codeEntry)
		delete(c.entries, gone.key)
		c.bytes -= gone.bytes
		evicted = append(evicted, gone)
	}
	return evicted, true
}

// CodeCacheStats says what a CodeCache holds and how often it was asked.
type CodeCacheStats struct {
	// MaxBytes is how much memory the code the cache holds may take.
	MaxBytes int64
	// Entries is how many entries the cache holds, and Bytes about how much
	// memory they take.
	Entries int
	Bytes   int64
	// Hits and Misses count the lookups that found code and those that did
	// not. Each miss of code that compiles is a compilation.
	Hits, Misses uint64
}

// Stats returns what the cache holds and how often it was asked.
func (c *CodeCache) Stats() CodeCacheStats {
	if c == nil {
		return CodeCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return CodeCacheStats{MaxBytes: c.maxBytes, Entries: len(c.entries), Bytes: c.bytes, Hits: c.hits, Misses: c.misses}
}
