package cefasdb

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Activations whose callers were answered before they were recorded are
// stored together, each as RecordActivation stores it: its final state, its
// log, its tombstone and its entries in the lists of activations.
func testRecordActivations(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	check(t, a.RecordActivations(ctx, nil))

	var recs []domain.FinishedActivation
	for i := range 5 {
		rec := finished(tenant, fmt.Sprint("together-", i))
		rec.StartMS = int64(100 + i)
		if i == 3 {
			rec.Function = "refund"
		}
		recs = append(recs, domain.FinishedActivation{Activation: rec, Logs: []string{"line of", fmt.Sprint(i)}, TTL: time.Hour})
	}
	// One that logged nothing has an empty log, not a missing one.
	recs[4].Logs = nil
	check(t, a.RecordActivations(ctx, recs))

	for _, r := range recs {
		id := r.Activation.ActivationID
		got := must(b.GetActivation(ctx, tenant, id))
		if got.Status != "success" || got.Function != r.Activation.Function || got.DurationMS != 7 {
			t.Fatalf("%s: record = %+v", id, got)
		}
		if terminal, _, err := b.IsActivationTerminal(ctx, tenant, id); err != nil || !terminal {
			t.Fatalf("%s: terminal = %v, err = %v", id, terminal, err)
		}
		page := must(b.ListLogs(ctx, tenant, id, 0, 10))
		if !page.End || page.Truncated || strings.Join(page.Lines, "|") != strings.Join(r.Logs, "|") {
			t.Fatalf("%s: log = %+v", id, page)
		}
		// It is over: a delivery of the same activation does not start it.
		if started := must(b.StartActivation(ctx, running(tenant, id), time.Hour)); started {
			t.Fatalf("%s started again", id)
		}
	}
	listed, _ := must2(b.ListActivations(ctx, tenant, domain.ActivationFilter{}, "", 10))
	if len(listed) != len(recs) || listed[0].ActivationID != "together-4" || listed[4].ActivationID != "together-0" {
		t.Fatalf("the tenant lists %d activations: %+v", len(listed), listed)
	}
	of, _ := must2(b.ListActivations(ctx, tenant, domain.ActivationFilter{Namespace: "default", Function: "refund"}, "", 10))
	if len(of) != 1 || of[0].ActivationID != "together-3" {
		t.Fatalf("the function lists %+v", of)
	}

	// The limits on the result and on the log hold as they do one by one.
	capped := finished(tenant, "capped-together")
	capped.Result = &domain.FunctionResponse{StatusCode: 200, Body: strings.Repeat("é", a.limits.MaxResultBytes)}
	check(t, a.RecordActivations(ctx, []domain.FinishedActivation{{Activation: capped, Logs: []string{strings.Repeat("a", a.limits.MaxLogBytes), "never"}, TTL: time.Hour}}))
	if got := must(b.GetActivation(ctx, tenant, "capped-together")); !got.ResultTruncated || len(got.Result.Body) > a.limits.MaxResultBytes {
		t.Fatalf("result of %d bytes, truncated = %v", len(got.Result.Body), got.ResultTruncated)
	}
	if page := must(b.ListLogs(ctx, tenant, "capped-together", 0, 10)); !page.Truncated || len(page.Lines) != 2 {
		t.Fatalf("log truncated = %v with %d lines", page.Truncated, len(page.Lines))
	}

	// The record and the log go when their time is over, and the tombstone
	// tells the expired activation from one that never existed.
	_, err := later(b, 2*time.Hour).GetActivation(ctx, tenant, "together-0")
	if codeOf(err) != cserrors.CSActivationTTLExpired {
		t.Fatalf("an expired activation: %v", err)
	}
}

func must2[T, U any](first T, second U, err error) (T, U) {
	if err != nil {
		panic(err)
	}
	return first, second
}
