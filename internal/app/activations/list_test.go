package activations

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

type listStore struct {
	filter domain.ActivationFilter
	after  string
	limit  int
}

func (l *listStore) ListActivations(_ context.Context, _ string, filter domain.ActivationFilter, after string, limit int) ([]domain.Activation, string, error) {
	l.filter, l.after, l.limit = filter, after, limit
	return []domain.Activation{{ActivationID: "act_1"}}, "", nil
}

func TestTheListAsksTheStoreForTheQueryAndBoundsItsScan(t *testing.T) {
	store := &listStore{}
	items, next, err := NewLister(store).List(t.Context(), "acme", Query{
		Namespace: "ns1", Function: "fn1", Status: "error", SinceMS: 1, UntilMS: 2, Page: paging.Request{Limit: 5, After: "pos"},
	})
	if err != nil || len(items) != 1 || next != "" {
		t.Fatalf("List = %+v, %q, %v", items, next, err)
	}
	want := domain.ActivationFilter{Namespace: "ns1", Function: "fn1", Status: "error", SinceMS: 1, UntilMS: 2, Scan: ScanPerPage}
	if store.filter != want || store.after != "pos" || store.limit != 5 {
		t.Fatalf("asked %+v after %q for %d", store.filter, store.after, store.limit)
	}
	var cs *cserrors.CSError
	for _, q := range []Query{{SinceMS: -1}, {UntilMS: -1}} {
		if _, _, err := NewLister(store).List(t.Context(), "acme", q); !errors.As(err, &cs) || cs.Code != cserrors.CSValidationFailed {
			t.Errorf("List(%+v) = %v, want CS_VALIDATION_FAILED", q, err)
		}
	}
}
