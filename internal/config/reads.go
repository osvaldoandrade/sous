package config

import (
	"fmt"
	"time"
)

// InvocationReads is how the roles of a process read what an invocation
// names from the storage (server.invocation_reads): the caches they share,
// and how long a read may take. Every setting left out, or zero, takes its
// default, except CacheEntries, which turns the caches off at zero.
type InvocationReads struct {
	// CacheEntries is how many records of each kind the caches keep: live
	// functions, aliases, versions, verified signatures and the egress
	// policies of tenants. Nil means DefaultCacheEntries; zero keeps none.
	CacheEntries *int `yaml:"cache_entries"`
	// CacheTTLMS is how long the caches trust a record that can change: a
	// function that was live, where an alias pointed, a signature that
	// verified, the egress policy of a tenant. A change made through the
	// process itself is seen at once; one made through another process,
	// within this time.
	CacheTTLMS int `yaml:"cache_ttl_ms"`
	// AttemptTimeoutMS is how long one attempt of a read may take, and
	// Attempts how many attempts are made, before the invocation fails with
	// CS_STORAGE_UNAVAILABLE.
	AttemptTimeoutMS int `yaml:"attempt_timeout_ms"`
	Attempts         int `yaml:"attempts"`
}

// The defaults of server.invocation_reads, and its bounds.
const (
	DefaultCacheEntries   = 10000
	DefaultCacheTTL       = time.Second
	DefaultAttemptTimeout = 300 * time.Millisecond
	DefaultReadAttempts   = 2

	MaxCacheEntries     = 1_000_000
	MaxCacheTTLMS       = 60_000
	MaxAttemptTimeoutMS = 30_000
	MaxReadAttempts     = 10
)

// InvocationReading is server.invocation_reads with its defaults in place.
type InvocationReading struct {
	CacheEntries int
	CacheTTL     time.Duration
	Attempt      time.Duration
	Attempts     int
}

// InvocationReading returns how the roles read what an invocation names.
func (c Config) InvocationReading() InvocationReading {
	reads := c.Server.InvocationReads
	entries := DefaultCacheEntries
	if reads.CacheEntries != nil {
		entries = *reads.CacheEntries
	}
	attempts := reads.Attempts
	if attempts <= 0 {
		attempts = DefaultReadAttempts
	}
	return InvocationReading{
		CacheEntries: entries,
		CacheTTL:     millisOr(reads.CacheTTLMS, DefaultCacheTTL),
		Attempt:      millisOr(reads.AttemptTimeoutMS, DefaultAttemptTimeout),
		Attempts:     attempts,
	}
}

// validate checks the bounds of server.invocation_reads.
func (r InvocationReads) validate() error {
	const name = "server.invocation_reads."
	if entries := r.CacheEntries; entries != nil && (*entries < 0 || *entries > MaxCacheEntries) {
		return fmt.Errorf("%scache_entries must be between 0 and %d (got %d)", name, MaxCacheEntries, *entries)
	}
	for _, setting := range []struct {
		field    string
		value, n int
	}{
		{"cache_ttl_ms", r.CacheTTLMS, MaxCacheTTLMS},
		{"attempt_timeout_ms", r.AttemptTimeoutMS, MaxAttemptTimeoutMS},
		{"attempts", r.Attempts, MaxReadAttempts},
	} {
		if setting.value < 0 || setting.value > setting.n {
			return fmt.Errorf("%s%s must be between 0 and %d (got %d)", name, setting.field, setting.n, setting.value)
		}
	}
	return nil
}
