package schedules

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// readStore holds the schedule nightly, and lists it with the position
// "pos" after it.
type readStore struct{ after string }

func (r *readStore) GetSchedule(_ context.Context, tenant, namespace, name string) (domain.Schedule, error) {
	if name != "nightly" {
		return domain.Schedule{}, domain.NotFound("schedule")
	}
	return domain.Schedule{Tenant: tenant, Namespace: namespace, Name: name}, nil
}

func (r *readStore) ListSchedules(_ context.Context, _, _, after string, _ int) ([]domain.Schedule, string, error) {
	r.after = after
	return []domain.Schedule{{Name: "nightly"}}, "pos", nil
}

func TestReadsGetAndListTheSchedules(t *testing.T) {
	store := &readStore{}
	r := NewReads(store)
	if rec, err := r.Get(t.Context(), "acme", "ns1", "nightly"); err != nil || rec.Name != "nightly" {
		t.Fatalf("Get(nightly) = %+v, %v", rec, err)
	}
	if _, err := r.Get(t.Context(), "acme", "ns1", "hourly"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Get(hourly) = %v, want not found", err)
	}
	var cs *cserrors.CSError
	if _, err := r.Get(t.Context(), "acme", "ns1", "Bad/Name"); !errors.As(err, &cs) || cs.Code != cserrors.CSValidationName {
		t.Fatalf("Get(Bad/Name) = %v, want CS_VALIDATION_NAME_INVALID", err)
	}
	items, next, err := r.List(t.Context(), "acme", "ns1", paging.Request{Limit: 1, After: "x"})
	if err != nil || len(items) != 1 || store.after != "x" {
		t.Fatalf("List = %+v, %v; after %q", items, err, store.after)
	}
	if back, err := paging.Parse("1", next); err != nil || back.After != "pos" {
		t.Fatalf("the cursor %q reads %+v, %v", next, back, err)
	}
}
