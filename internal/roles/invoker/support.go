package invoker

import (
	"sync"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// bundleCache keeps the bundles that were read and checked, by digest. The
// digest names the content, so an entry never goes stale; the cache only
// bounds how many bundles and how many bytes it holds.
type bundleCache struct {
	maxEntries int
	maxBytes   int

	mu      sync.Mutex
	bytes   int
	entries map[string][]byte
	order   []string // least recently used first
	// capabilities are those of the manifests of the bundles held, as
	// capabilitiesOf read them.
	capabilities map[string]domain.ManifestCapabilities
	// hits and misses count the lookups that found a bundle and those that
	// did not.
	hits, misses uint64
}

var _ invocation.BundleCache = (*bundleCache)(nil)

func newBundleCache(maxEntries, maxBytes int) *bundleCache {
	return &bundleCache{maxEntries: maxEntries, maxBytes: maxBytes, entries: map[string][]byte{}, capabilities: map[string]domain.ManifestCapabilities{}}
}

// Get returns the bundle with the digest sha, if the cache holds it.
func (c *bundleCache) Get(sha string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	raw, ok := c.entries[sha]
	if ok {
		c.hits++
		c.touch(sha)
	} else {
		c.misses++
	}
	return raw, ok
}

// lookups returns how many lookups found a bundle and how many did not.
func (c *bundleCache) lookups() (hits, misses uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses
}

// Put keeps a bundle, and lets go of the least recently used ones that no
// longer fit.
func (c *bundleCache) Put(sha string, raw []byte) {
	if c.maxEntries <= 0 || c.maxBytes <= 0 || len(raw) > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[sha]; ok {
		c.touch(sha)
		return
	}
	c.entries[sha] = raw
	c.order = append(c.order, sha)
	c.bytes += len(raw)
	for len(c.order) > c.maxEntries || c.bytes > c.maxBytes {
		oldest := c.order[0]
		c.order = c.order[1:]
		c.bytes -= len(c.entries[oldest])
		delete(c.entries, oldest)
		delete(c.capabilities, oldest)
	}
}

// capabilitiesOf returns the capabilities of the manifest of raw, the bundle
// whose digest is sha, which it reads once for as long as the cache holds
// the bundle: the digest names the content. A bundle the cache does not
// hold, or a nil cache, has its manifest read every time.
func (c *bundleCache) capabilitiesOf(sha string, raw []byte) domain.ManifestCapabilities {
	if c == nil {
		return capabilitiesOfBundle(raw)
	}
	c.mu.Lock()
	caps, known := c.capabilities[sha]
	c.mu.Unlock()
	if known {
		return caps
	}
	caps = capabilitiesOfBundle(raw)
	c.mu.Lock()
	if _, held := c.entries[sha]; held {
		c.capabilities[sha] = caps
	}
	c.mu.Unlock()
	return caps
}

// size returns how many bundles the cache holds and how many bytes they are.
func (c *bundleCache) size() (items, bytes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries), c.bytes
}

// touch moves sha to the end of the order. The caller holds the lock.
func (c *bundleCache) touch(sha string) {
	if last := len(c.order) - 1; last >= 0 && c.order[last] == sha {
		return // used last already
	}
	for i, s := range c.order {
		if s == sha {
			c.order = append(append(c.order[:i:i], c.order[i+1:]...), sha)
			return
		}
	}
}
