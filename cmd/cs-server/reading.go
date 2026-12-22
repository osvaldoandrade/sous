package main

import (
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/cache"
	"github.com/osvaldoandrade/sous/internal/roles"
)

// keepReading gives the roles of the process how they read what an
// invocation names, as server.invocation_reads says: the budget of each
// read and, unless cache_entries is 0, the caches they share, whose lookups
// the metrics of the process count. The roles then change the storage
// through a wrapper that makes the caches forget what each change touches,
// so that a change made in this process is seen by its invocations at once.
func keepReading(deps *roles.Deps) {
	settings := deps.Config.InvocationReading()
	deps.Reading.Budget = invocation.ReadBudget{Attempt: settings.Attempt, Attempts: settings.Attempts}
	if deps.Tracing != nil {
		deps.Reading.Trace = deps.Tracing
	}
	if settings.CacheEntries <= 0 {
		return
	}
	caches := cache.NewInvocations(settings.CacheEntries, settings.CacheTTL, nil)
	for _, named := range caches.Lookups() {
		deps.Metrics.Cache(named.Name, named.Read)
	}
	deps.Store = caches.Store(deps.Store)
	deps.Reading.Caches = caches.Caches()
	deps.EgressPolicies = caches.EgressPolicies()
}
