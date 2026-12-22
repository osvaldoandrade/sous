package schedules

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// ReadStore reads the schedules of a namespace. ListSchedules returns a page
// from the position after on and the position of the page after it, empty
// after the last. persistence.Provider satisfies it.
type ReadStore interface {
	GetSchedule(ctx context.Context, tenant, namespace, name string) (domain.Schedule, error)
	ListSchedules(ctx context.Context, tenant, namespace, after string, limit int) ([]domain.Schedule, string, error)
}

// Reads holds the use cases that read schedules.
type Reads struct {
	store ReadStore
}

// NewReads returns the use cases over store.
func NewReads(store ReadStore) *Reads { return &Reads{store: store} }

// Get returns a schedule of the namespace. A name that breaks the rule of
// names is CS_VALIDATION_NAME_INVALID, and one of no schedule not found.
func (r *Reads) Get(ctx context.Context, tenant, namespace, name string) (domain.Schedule, error) {
	if err := domain.ValidateResourceName("schedule", name); err != nil {
		return domain.Schedule{}, err
	}
	rec, err := r.store.GetSchedule(ctx, tenant, namespace, name)
	if err != nil {
		return domain.Schedule{}, fmt.Errorf("read the schedule: %w", err)
	}
	return rec, nil
}

// List returns a page of the schedules of a namespace, by name, and the
// cursor of the next page, empty after the last.
func (r *Reads) List(ctx context.Context, tenant, namespace string, page paging.Request) ([]domain.Schedule, string, error) {
	items, next, err := r.store.ListSchedules(ctx, tenant, namespace, page.After, page.Limit)
	if err != nil {
		return nil, "", fmt.Errorf("list the schedules: %w", err)
	}
	return items, paging.NextCursor(next, next != ""), nil
}
