package cefasdb

import (
	"context"
	"testing"
	"time"
)

// A page says whether it reaches the end of a whole log: never before the
// activation finished, and also for a log without lines.
func testLogEnds(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	check(t, wantTrue(a.StartActivation(ctx, running(tenant, "a1"), time.Hour)))
	if page := must(b.ListLogs(ctx, tenant, "a1", 0, 10)); page.End || len(page.Lines) != 0 {
		t.Fatalf("the log of a running activation = %+v", page)
	}
	check(t, wantTrue(a.CompleteActivation(ctx, finished(tenant, "a1"), time.Hour)))
	if page := must(b.ListLogs(ctx, tenant, "a1", 0, 10)); page.End {
		t.Fatalf("a log not saved yet = %+v", page)
	}
	check(t, a.SaveActivationLogs(ctx, finished(tenant, "a1"), []string{"one", "two", "three"}, time.Hour))
	for _, c := range []struct {
		offset, limit int64
		lines         int
		end           bool
	}{{0, 2, 2, false}, {2, 2, 1, true}, {1, 2, 2, true}, {3, 2, 0, true}, {9, 2, 0, true}} {
		if page := must(b.ListLogs(ctx, tenant, "a1", c.offset, c.limit)); page.End != c.end || len(page.Lines) != c.lines {
			t.Errorf("from %d, %d lines: %+v", c.offset, c.limit, page)
		}
	}

	check(t, a.RecordActivation(ctx, finished(tenant, "quiet"), nil, time.Hour))
	if page := must(b.ListLogs(ctx, tenant, "quiet", 0, 10)); !page.End || page.Lines == nil || len(page.Lines) != 0 {
		t.Fatalf("the log of an activation that logged nothing = %+v", page)
	}
	if page := must(b.ListLogs(ctx, tenant, "never", 0, 10)); page.End {
		t.Fatalf("the log of an activation that is not there = %+v", page)
	}
}
