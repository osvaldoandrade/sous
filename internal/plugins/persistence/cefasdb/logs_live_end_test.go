package cefasdb

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// An activation that is on record only once it ended reads as running while
// its live log is written. When its run is over and stored no end, its log
// ends after the lines there are, and it is not found; the end stored late
// is read all the same.
func testLiveLogEnds(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	run := func(id, name string) domain.LiveLogRun {
		return domain.LiveLogRun{Activation: running(tenant, id), Run: name, Until: time.Now().Add(time.Minute), TTL: time.Hour}
	}
	lines := func(id, name string, n int) {
		t.Helper()
		check(t, a.AppendLiveLog(ctx, domain.LiveLogPart{Tenant: tenant, ActivationID: id, Run: name, Lines: numbered(name, 0, n), TTL: time.Hour}))
	}
	page := func(s *Store, id string, offset int64) persistence.LogPage {
		t.Helper()
		return must(s.ListLogs(ctx, tenant, id, offset, 10))
	}
	after := later(b, 2*time.Minute)

	// While it runs, before its first line and after it.
	check(t, a.StartLiveLog(ctx, run("a1", "r1")))
	if rec := must(b.GetActivation(ctx, tenant, "a1")); rec.Status != domain.ActivationRunning || rec.ActivationID != "a1" {
		t.Fatalf("the activation that runs = %+v", rec)
	}
	if finished, _, err := b.IsActivationTerminal(ctx, tenant, "a1"); err != nil || finished {
		t.Fatalf("it is finished: %v, %v", finished, err)
	}
	if p := page(b, "a1", 0); p.End || len(p.Lines) != 0 {
		t.Fatalf("its log before a line = %+v", p)
	}
	lines("a1", "r1", 2)
	if p := page(b, "a1", 2); p.End {
		t.Fatalf("the log ended while the function runs: %+v", p)
	}

	// Nothing ended it, and it can no longer run.
	if p := page(after, "a1", 0); p.End || !slices.Equal(p.Lines, numbered("r1", 0, 2)) {
		t.Fatalf("the lines of the run that is over = %+v", p)
	}
	if p := page(after, "a1", 2); !p.End || len(p.Lines) != 0 || p.Next != 2 {
		t.Fatalf("the end of the lines of the run that is over = %+v", p)
	}
	if _, err := after.GetActivation(ctx, tenant, "a1"); codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("the activation of the run that is over: %v", err)
	}

	// Its end arrives late.
	check(t, a.RecordActivation(ctx, finished(tenant, "a1"), numbered("r1", 0, 3), time.Hour))
	if p := page(after, "a1", 2); !p.End || !slices.Equal(p.Lines, numbered("r1", 2, 1)) {
		t.Fatalf("the log stored late = %+v", p)
	}
	if rec := must(after.GetActivation(ctx, tenant, "a1")); rec.Status != "success" {
		t.Fatalf("the activation stored late = %+v", rec)
	}

	// A run is ended by itself, and never by an earlier one.
	check(t, a.StartLiveLog(ctx, run("a2", "r1")))
	check(t, a.StartLiveLog(ctx, run("a2", "r2")))
	check(t, a.EndLiveLog(ctx, run("a2", "r1")))
	if p := page(b, "a2", 0); p.End {
		t.Fatal("an earlier run ended the log of the one that runs")
	}
	check(t, a.EndLiveLog(ctx, run("a2", "r2")))
	if p := page(b, "a2", 0); !p.End {
		t.Fatalf("the log of a run that ended = %+v", p)
	}
	if _, err := b.GetActivation(ctx, tenant, "a2"); codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("the activation of a run that ended: %v", err)
	}

	// Queued work on record as running goes on, whatever an earlier run of
	// the same activation left.
	check(t, a.StartLiveLog(ctx, run("a3", "r1")))
	check(t, wantTrue(a.StartActivation(ctx, running(tenant, "a3"), time.Hour)))
	if p := page(after, "a3", 0); p.End {
		t.Fatal("the log of queued work that runs ended")
	}
}

// The lines written live are removed once the log is stored whole, those of
// the run named and no others. A reader goes on from where it was.
func testDropLiveLog(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	for _, name := range []string{"r1", "r10"} {
		check(t, a.AppendLiveLog(ctx, domain.LiveLogPart{Tenant: tenant, ActivationID: "a1", Run: name, Lines: numbered(name, 0, 600), TTL: time.Hour}))
	}
	check(t, a.RecordActivation(ctx, finished(tenant, "a1"), numbered("r10", 0, 601), time.Hour))
	stored := func(name string) int {
		p := activationPartition(tenant, "a1")
		low, high := p.under(liveLogRow, name)
		return len(must(b.db.list(ctx, p, low, high, 0)))
	}
	check(t, a.DropLiveLog(ctx, tenant, "a1", "r1"))
	if one, other := stored("r1"), stored("r10"); one != 0 || other != 3 {
		t.Fatalf("%d rows of the run and %d of the other, want 0 and 3", one, other)
	}
	check(t, a.DropLiveLog(ctx, tenant, "a1", "r10"))
	check(t, a.DropLiveLog(ctx, tenant, "a1", "r10"))
	if n := stored("r10"); n != 0 {
		t.Fatalf("%d rows left", n)
	}
	if p := must(b.ListLogs(ctx, tenant, "a1", 599, 10)); !p.End || !slices.Equal(p.Lines, numbered("r10", 599, 2)) {
		t.Fatalf("the log after the removal = %+v", p)
	}
}

// Of a delivery that starts a queued activation and others that abandon it,
// one has its way; an activation that is not queued is not abandoned.
func testAbandonActivation(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	abandoned := finished(tenant, "q1")
	abandoned.Status = "error"
	if must(a.AbandonActivation(ctx, abandoned, time.Hour)) {
		t.Fatal("abandoned an activation that is not on record")
	}
	check(t, wantTrue(a.StartActivation(ctx, queuedRecord(tenant, "q1"), time.Hour)))
	if won := race(t, 12, a, b, func(s *Store, _ int) (bool, error) {
		return s.AbandonActivation(ctx, abandoned, time.Hour)
	}); won != 1 {
		t.Fatalf("%d of 12 abandoned it, want 1", won)
	}
	if must(b.StartActivation(ctx, running(tenant, "q1"), time.Hour)) {
		t.Fatal("an abandoned activation started")
	}
	check(t, wantTrue(a.StartActivation(ctx, queuedRecord(tenant, "q2"), time.Hour)))
	check(t, wantTrue(b.StartActivation(ctx, running(tenant, "q2"), time.Hour)))
	abandoned.ActivationID = "q2"
	if must(a.AbandonActivation(ctx, abandoned, time.Hour)) {
		t.Fatal("abandoned an activation that runs")
	}
	check(t, wantTrue(b.CompleteActivation(ctx, finished(tenant, "q2"), time.Hour)))
	if must(a.AbandonActivation(ctx, abandoned, time.Hour)) {
		t.Fatal("abandoned an activation that ended")
	}
}
