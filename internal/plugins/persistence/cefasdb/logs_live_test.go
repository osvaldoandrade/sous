package cefasdb

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// numbered returns n lines whose text names their place, from first on.
func numbered(prefix string, first, n int) []string {
	lines := make([]string, n)
	for i := range lines {
		lines[i] = fmt.Sprintf("%s %d", prefix, first+i)
	}
	return lines
}

// The lines of a log written while its activation runs are read while it
// runs, page by page, and never as the end of the log. A later run of the
// same activation writes a log of its own, which readers see from then on;
// once the log is stored whole at the end, readers see that one, whatever a
// late write of a run does afterwards.
func testLiveLogs(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	part := func(run string, first int, lines []string) domain.LiveLogPart {
		return domain.LiveLogPart{Tenant: tenant, ActivationID: "a1", Run: run, First: int64(first), Lines: lines, TTL: time.Hour}
	}
	check(t, wantTrue(a.StartActivation(ctx, running(tenant, "a1"), time.Hour)))
	if page := must(b.ListLogs(ctx, tenant, "a1", 0, 10)); page.End || len(page.Lines) != 0 {
		t.Fatalf("a log nothing was written of = %+v", page)
	}

	check(t, a.AppendLiveLog(ctx, part("r1", 0, numbered("one", 0, 3))))
	page := must(b.ListLogs(ctx, tenant, "a1", 0, 10))
	if page.End || page.Next != 3 || !slices.Equal(page.Lines, numbered("one", 0, 3)) {
		t.Fatalf("the first lines = %+v", page)
	}
	// A part longer than a row of lines, after the first.
	check(t, a.AppendLiveLog(ctx, part("r1", 3, numbered("one", 3, 300))))
	for _, c := range []struct{ offset, limit, want int }{{2, 5, 5}, {250, 100, 53}, {0, 303, 303}, {302, 9, 1}, {303, 9, 0}, {900, 9, 0}} {
		page := must(b.ListLogs(ctx, tenant, "a1", int64(c.offset), int64(c.limit)))
		if page.End || len(page.Lines) != c.want || page.Next != int64(c.offset+c.want) {
			t.Fatalf("from %d, %d lines: %d lines, next %d, end %v", c.offset, c.limit, len(page.Lines), page.Next, page.End)
		}
		if c.want > 0 && !slices.Equal(page.Lines, numbered("one", c.offset, c.want)) {
			t.Fatalf("from %d: %q", c.offset, page.Lines)
		}
	}

	// A second run of the activation starts its log over; the rows of the
	// first, which it does not overwrite, are not read.
	check(t, a.AppendLiveLog(ctx, part("r2", 0, numbered("two", 0, 2))))
	if page := must(b.ListLogs(ctx, tenant, "a1", 0, 400)); page.End || !slices.Equal(page.Lines, numbered("two", 0, 2)) {
		t.Fatalf("the log of the second run = %+v", page)
	}

	// The log stored at the end is the log from then on.
	check(t, wantTrue(a.CompleteActivation(ctx, finished(tenant, "a1"), time.Hour)))
	final := append(numbered("two", 0, 2), "the end")
	check(t, a.SaveActivationLogs(ctx, finished(tenant, "a1"), final, time.Hour))
	check(t, a.AppendLiveLog(ctx, part("r2", 2, []string{"late"})))
	if page := must(b.ListLogs(ctx, tenant, "a1", 0, 10)); !page.End || !slices.Equal(page.Lines, final) {
		t.Fatalf("the log stored at the end = %+v", page)
	}

	if page := must(b.ListLogs(ctx, newTenant(), "a1", 0, 10)); len(page.Lines) != 0 {
		t.Fatalf("another tenant reads %d lines", len(page.Lines))
	}
	check(t, a.AppendLiveLog(ctx, domain.LiveLogPart{Tenant: tenant, ActivationID: "a2", Run: "r", Lines: []string{"x"}, TTL: time.Hour}))
	if page := must(later(b, 2*time.Hour).ListLogs(ctx, tenant, "a2", 0, 10)); len(page.Lines) != 0 {
		t.Fatalf("%d lines of a live log outlived it", len(page.Lines))
	}
	// A part without lines writes nothing.
	check(t, a.AppendLiveLog(ctx, domain.LiveLogPart{Tenant: tenant, ActivationID: "a3", Run: "r", TTL: time.Hour}))
	if page := must(b.ListLogs(ctx, tenant, "a3", 0, 10)); page.End || len(page.Lines) != 0 {
		t.Fatalf("a part without lines = %+v", page)
	}
}
