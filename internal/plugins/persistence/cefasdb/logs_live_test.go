package cefasdb

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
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

// When live lines went and CefasDB does not answer whether the log is stored
// whole, the read fails: it does not pass the lines before the gap for a page.
// Once CefasDB answers, the same read finds the whole log.
func TestAReadWhoseLiveLinesGoDuringAnOutage(t *testing.T) {
	ctx, tenant := context.Background(), newTenant()
	server := cefastest.Start(t)
	a := openStore(t, server.Config())
	check(t, a.AppendLiveLog(ctx, domain.LiveLogPart{Tenant: tenant, ActivationID: "a1", Run: "r", Lines: numbered("line", 0, 600), TTL: time.Hour}))
	final := numbered("final", 0, 601)
	reader, before, gone := later(a, 0), server.Calls("GetItem"), false
	clock := reader.db.now
	var refused atomic.Int64
	reader.db.now = func() time.Time {
		if !gone && server.Calls("GetItem") == before+2 {
			gone = true
			check(t, a.RecordActivation(ctx, finished(tenant, "a1"), final, time.Hour))
			check(t, a.db.remove(ctx, activationPartition(tenant, "a1").row(liveLogRow, "r", number(256))))
			// Only the third read of a single row, and its repeats, fail.
			server.Inject(func(method string) cefastest.Fault {
				if method != "GetItem" {
					return cefastest.None
				}
				refused.Add(1)
				return cefastest.Refuse
			})
		}
		return clock()
	}
	page, err := reader.ListLogs(ctx, tenant, "a1", 200, 500)
	if codeOf(err) != cserrors.CSStorageUnavailable || page.End || page.Next != 200 || len(page.Lines) != 0 {
		t.Fatalf("during the outage: %d lines, next %d, end %v, err = %v", len(page.Lines), page.Next, page.End, err)
	}
	if n := refused.Load(); n != callAttempts {
		t.Fatalf("%d reads were refused, want the third one, tried %d times", n, callAttempts)
	}
	server.Inject(nil)
	page = must(reader.ListLogs(ctx, tenant, "a1", 200, 500))
	if !page.End || !slices.Equal(page.Lines, final[200:]) {
		t.Fatalf("after the outage: %d lines, next %d, end %v", len(page.Lines), page.Next, page.End)
	}
}

// A row of live lines goes in the middle of a read that found no log stored
// whole. A page that lacks its lines is read from the log stored whole, if
// there is one by then, and otherwise holds the lines before the gap,
// without ending the log. A page that lacks none is not read again.
func TestAReadWhoseLiveLinesGo(t *testing.T) {
	for name, c := range map[string]struct {
		live          int   // lines written live, in rows of 256
		gone          int64 // the first line of the row that goes
		whole         bool  // the log, a line longer, is stored just before
		offset, limit int64
		want          []string
		end           bool
		reads         int // of single rows: the log, the live head, the log again,
		// and whether the run is over when there is no line to give
	}{
		"all, stored whole":      {2, 0, true, 0, 10, numbered("final", 0, 3), true, 3},
		"all, expired":           {2, 0, false, 0, 10, []string{}, false, 4},
		"a part, stored whole":   {600, 256, true, 200, 200, numbered("final", 200, 200), false, 3},
		"a part, expired":        {600, 256, false, 200, 200, numbered("line", 200, 56), false, 3},
		"none that the page has": {600, 512, true, 200, 200, numbered("line", 200, 200), false, 2},
		// The lines after the gap would fill the page.
		"the middle, stored whole": {1000, 256, true, 200, 500, numbered("final", 200, 500), false, 3},
		"the middle, expired":      {1000, 256, false, 200, 500, numbered("line", 200, 56), false, 3},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, tenant := context.Background(), newTenant()
			server := cefastest.Start(t)
			a := openStore(t, server.Config())
			check(t, a.AppendLiveLog(ctx, domain.LiveLogPart{Tenant: tenant, ActivationID: "a1", Run: "r", Lines: numbered("line", 0, c.live), TTL: time.Hour}))
			reader, before, gone := later(a, 0), server.Calls("GetItem"), false
			clock := reader.db.now
			// The reader looks at its clock after it read the head of the
			// live log, its second read, and before it reads the lines.
			reader.db.now = func() time.Time {
				if !gone && server.Calls("GetItem") == before+2 {
					gone = true
					if c.whole {
						check(t, a.RecordActivation(ctx, finished(tenant, "a1"), numbered("final", 0, c.live+1), time.Hour))
					}
					check(t, a.db.remove(ctx, activationPartition(tenant, "a1").row(liveLogRow, "r", number(c.gone))))
				}
				return clock()
			}
			page := must(reader.ListLogs(ctx, tenant, "a1", c.offset, c.limit))
			reads := server.Calls("GetItem") - before
			if !gone {
				t.Fatal("the row did not go during the read")
			}
			if page.End != c.end || page.Next != c.offset+int64(len(c.want)) || !slices.Equal(page.Lines, c.want) {
				t.Fatalf("%d lines, next %d, end %v: %q", len(page.Lines), page.Next, page.End, page.Lines)
			}
			if reads != c.reads {
				t.Fatalf("%d reads of single rows, want %d", reads, c.reads)
			}
			if c.whole {
				return
			}
			// The next page does not skip the gap either.
			next := must(reader.ListLogs(ctx, tenant, "a1", page.Next, c.limit))
			if next.End || next.Next != page.Next || len(next.Lines) != 0 {
				t.Fatalf("after the gap: %d lines, next %d, end %v", len(next.Lines), next.Next, next.End)
			}
		})
	}
}
