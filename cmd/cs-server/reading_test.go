package main

import (
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/cache"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The roles of a process share the caches that server.invocation_reads
// asks for, and change the storage through what makes them forget; every
// read of an invocation keeps to the budget, with caches or without.
func TestTheRolesShareTheReadingOfTheProcess(t *testing.T) {
	store := &testutil.FakePersistence{}
	budget := invocation.ReadBudget{Attempt: 300 * time.Millisecond, Attempts: 2}

	deps := roles.Deps{Config: config.Config{}, Store: store}
	keepReading(&deps)
	if _, ok := deps.Store.(*cache.Store); !ok || deps.Reading.Budget != budget ||
		deps.Reading.Caches.Functions == nil || deps.Reading.Caches.Aliases == nil || deps.Reading.Caches.Versions == nil ||
		deps.Reading.Caches.Signatures == nil || deps.EgressPolicies == nil {
		t.Fatalf("with the defaults: store %T, reading %+v, egress %v", deps.Store, deps.Reading, deps.EgressPolicies)
	}

	none := 0
	deps = roles.Deps{Config: config.Config{}, Store: store}
	deps.Config.Server.InvocationReads.CacheEntries = &none
	keepReading(&deps)
	if deps.Store != store || deps.Reading != (invocation.Reading{Budget: budget}) || deps.EgressPolicies != nil {
		t.Fatalf("without caches: store %T, reading %+v, egress %v", deps.Store, deps.Reading, deps.EgressPolicies)
	}
}
