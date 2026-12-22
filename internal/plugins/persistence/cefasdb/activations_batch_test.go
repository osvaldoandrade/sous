package cefasdb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
)

// answered returns n activations of tenant whose callers were answered, each
// with lines of its log.
func answered(tenant string, n int, lines []string) []domain.FinishedActivation {
	recs := make([]domain.FinishedActivation, n)
	for i := range recs {
		rec := finished(tenant, fmt.Sprintf("answered-%03d", i))
		recs[i] = domain.FinishedActivation{Activation: rec, Logs: lines, TTL: time.Hour}
	}
	return recs
}

// Many activations take one write of CefasDB, and so one wait for its disk,
// as long as their rows fit one batch; more take as few writes as they fit.
func TestActivationsAreRecordedInAsFewWritesAsTheyFit(t *testing.T) {
	server := cefastest.Start(t)
	s := openStore(t, server.Config())
	ctx, tenant := context.Background(), newTenant()
	check(t, s.Ping(ctx))
	writes := func(recs []domain.FinishedActivation) int {
		t.Helper()
		before := server.Calls("BatchWriteItem")
		check(t, s.RecordActivations(ctx, recs))
		return server.Calls("BatchWriteItem") - before
	}
	// Six rows each: the record, two entries of lists, the lines, the log
	// and the tombstone.
	if n := writes(answered(tenant, 64, []string{"a line"})); n != 1 {
		t.Fatalf("64 activations took %d writes, want 1", n)
	}
	if n := writes(answered(newTenant(), 100, []string{"a line"})); n != 2 {
		t.Fatalf("100 activations, 600 rows, took %d writes, want 2", n)
	}
	// Four logs of 1 MiB are more than one message to CefasDB carries.
	long := []string{strings.Repeat("x", s.limits.MaxLogBytes/2), strings.Repeat("y", s.limits.MaxLogBytes/2-64)}
	if n := writes(answered(newTenant(), 4, long)); n < 2 || n > 4 {
		t.Fatalf("four activations of 1 MiB took %d writes", n)
	}
}

// A write of many activations that fails after some of its batches were
// stored leaves each activation whole or not there at all: never a record
// without its log, nor a log without its record.
func TestActivationsRecordedTogetherAreWholeOrAbsent(t *testing.T) {
	server := cefastest.Start(t)
	s := openStore(t, server.Config())
	ctx, tenant := context.Background(), newTenant()
	check(t, s.Ping(ctx))
	batches := 0
	server.Inject(func(method string) cefastest.Fault {
		if method != "BatchWriteItem" {
			return cefastest.None
		}
		if batches++; batches > 1 {
			return cefastest.Refuse
		}
		return cefastest.None
	})
	recs := answered(tenant, 100, []string{"one", "two"})
	if err := s.RecordActivations(ctx, recs); err == nil {
		t.Fatal("a write CefasDB refused succeeded")
	}
	server.Inject(nil)
	whole, absent := 0, 0
	for _, r := range recs {
		id := r.Activation.ActivationID
		if _, err := s.GetActivation(ctx, tenant, id); errors.Is(err, persistence.ErrNotFound) {
			absent++
			continue
		} else if err != nil {
			t.Fatal(err)
		}
		if page := must(s.ListLogs(ctx, tenant, id, 0, 10)); !page.End || len(page.Lines) != 2 {
			t.Fatalf("%s is on record without its whole log: %+v", id, page)
		}
		whole++
	}
	if whole == 0 || absent == 0 {
		t.Fatalf("%d whole and %d absent: the write did not fail half way", whole, absent)
	}
}
