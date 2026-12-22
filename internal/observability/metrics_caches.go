package observability

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// cacheLookups serves the lookups of the caches of a process: how often each
// found what it was asked for (cs_cache_hits_total) and how often it had to
// read or compile it (cs_cache_misses_total), by the name of the cache. The
// caches keep their own counts; this reads them when Prometheus scrapes.
type cacheLookups struct {
	hits, misses *prometheus.Desc

	mu     sync.Mutex
	names  []string
	counts map[string]func() (hits, misses uint64)
}

func newCacheLookups() *cacheLookups {
	return &cacheLookups{
		hits: prometheus.NewDesc("cs_cache_hits_total",
			"Lookups of a cache of the process that found what they looked for, by cache.", []string{"cache"}, nil),
		misses: prometheus.NewDesc("cs_cache_misses_total",
			"Lookups of a cache of the process that had to read or compile what they looked for, by cache.", []string{"cache"}, nil),
		counts: map[string]func() (uint64, uint64){},
	}
}

func (c *cacheLookups) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.hits
	ch <- c.misses
}

func (c *cacheLookups) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, name := range c.names {
		hits, misses := c.counts[name]()
		ch <- prometheus.MustNewConstMetric(c.hits, prometheus.CounterValue, float64(hits), name)
		ch <- prometheus.MustNewConstMetric(c.misses, prometheus.CounterValue, float64(misses), name)
	}
}

// Cache serves the lookups of the cache name, which read returns as it
// counts them: cs_cache_hits_total{cache=name} and
// cs_cache_misses_total{cache=name}. The names are those of the caches of
// Sous, a set that does not grow: function, alias, version, signature,
// egress, bundle and code. A name given again replaces the one before.
func (m *Metrics) Cache(name string, read func() (hits, misses uint64)) {
	if m == nil {
		return
	}
	c := m.caches
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.counts[name]; !ok {
		c.names = append(c.names, name)
	}
	c.counts[name] = read
}
