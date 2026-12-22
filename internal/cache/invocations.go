package cache

import (
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// Invocations are the caches that the roles of one process share for the
// invocations they resolve and run.
//
// What can change is trusted for the TTL of the caches after it was read:
// that a function is live, the version an alias points at, a signature that
// verified, the egress policy of a tenant. A change made through the Store
// of the same process is seen at once; one made by another process is seen
// within the TTL. A version, which never changes, is kept until it is pushed
// out, for the function as it was created (invocation.VersionKey).
type Invocations struct {
	functions  *Cache[invocation.FunctionKey, domain.Function]
	aliases    *Cache[invocation.AliasKey, int64]
	versions   *Cache[invocation.VersionKey, domain.Version]
	signatures *Cache[invocation.SignatureKey, struct{}]
	egress     *Cache[string, *egress.Policy]
}

// NewInvocations returns the caches of a process, each of up to entries
// values, trusting what can change for ttl. now tells the time; time.Now
// when nil.
func NewInvocations(entries int, ttl time.Duration, now func() time.Time) *Invocations {
	changing := Options{Entries: entries, TTL: ttl, Now: now}
	return &Invocations{
		functions:  New[invocation.FunctionKey, domain.Function](changing),
		aliases:    New[invocation.AliasKey, int64](changing),
		versions:   New[invocation.VersionKey, domain.Version](Options{Entries: entries, Now: now}),
		signatures: New[invocation.SignatureKey, struct{}](changing),
		egress:     New[string, *egress.Policy](changing),
	}
}

// Caches returns the caches of the resolutions of invocations.
func (c *Invocations) Caches() invocation.Caches {
	return invocation.Caches{Functions: c.functions, Aliases: c.aliases, Versions: c.versions, Signatures: c.signatures}
}

// Named is a cache of a process, named for what it keeps, with the count of
// its lookups.
type Named struct {
	Name string
	// Read returns how many loads found a value and how many read one.
	Read func() (hits, misses uint64)
}

// Lookups returns the caches of the process, by name: function, alias,
// version, signature and egress.
func (c *Invocations) Lookups() []Named {
	return []Named{
		{"function", c.functions.Lookups},
		{"alias", c.aliases.Lookups},
		{"version", c.versions.Lookups},
		{"signature", c.signatures.Lookups},
		{"egress", c.egress.Lookups},
	}
}

// EgressPolicies returns the cache of the egress policies of the tenants, as
// the invoker applies them.
func (c *Invocations) EgressPolicies() invocation.Cache[string, *egress.Policy] {
	return c.egress
}

// functionChanged forgets a function that was deleted or purged, and its
// aliases and versions.
func (c *Invocations) functionChanged(fn invocation.FunctionKey) {
	c.functions.Forget(func(key invocation.FunctionKey) bool { return key == fn })
	c.aliases.Forget(func(key invocation.AliasKey) bool { return key.FunctionKey == fn })
	c.versions.Forget(func(key invocation.VersionKey) bool { return key.FunctionKey == fn })
}

// aliasChanged forgets where an alias of a function pointed.
func (c *Invocations) aliasChanged(fn invocation.FunctionKey, alias string) {
	c.aliases.Forget(func(key invocation.AliasKey) bool { return key.FunctionKey == fn && key.Alias == alias })
}

// egressChanged forgets the egress policy of a tenant.
func (c *Invocations) egressChanged(tenant string) {
	c.egress.Forget(func(key string) bool { return key == tenant })
}

// signingKeysChanged forgets every signature that a key of the tenant
// verified.
func (c *Invocations) signingKeysChanged(tenant string) {
	c.signatures.Forget(func(key invocation.SignatureKey) bool { return key.Tenant == tenant })
}
