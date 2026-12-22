package activations

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// ListStore reads the lists of the finished activations of a tenant: a page
// of those filter selects, newest first, from the position after on, and
// the position of the page after it, empty after the last.
// persistence.Provider satisfies it.
type ListStore interface {
	ListActivations(ctx context.Context, tenant string, filter domain.ActivationFilter, after string, limit int) ([]domain.Activation, string, error)
}

// ScanPerPage is how many stored activations a page looks at, at most, to
// find the ones its query selects. A page that reaches it holds fewer than
// its limit and has a cursor.
const ScanPerPage = 1000

// Query selects the activations a list returns, and the page of them. A
// field left at its zero value selects every activation.
type Query struct {
	Namespace string
	Function  string
	Status    string
	// SinceMS and UntilMS keep the activations that started at or after
	// SinceMS and before UntilMS, in Unix milliseconds.
	SinceMS int64
	UntilMS int64
	Page    paging.Request
}

// Lister lists the activations of a tenant.
type Lister struct {
	store ListStore
}

// NewLister returns the lister over store.
func NewLister(store ListStore) *Lister { return &Lister{store: store} }

// List returns a page of the finished activations of the tenant that q
// selects, newest first, and the cursor of the next page, empty after the
// last. An activation is listed once it finished, without its result and
// the stack of its error. A time before 1970 is CS_VALIDATION_FAILED.
func (l *Lister) List(ctx context.Context, tenant string, q Query) ([]domain.Activation, string, error) {
	if q.SinceMS < 0 || q.UntilMS < 0 {
		return nil, "", cserrors.New(cserrors.CSValidationFailed, "since and until must not be negative")
	}
	filter := domain.ActivationFilter{
		Namespace: q.Namespace, Function: q.Function, Status: q.Status,
		SinceMS: q.SinceMS, UntilMS: q.UntilMS, Scan: ScanPerPage,
	}
	items, next, err := l.store.ListActivations(ctx, tenant, filter, q.Page.After, q.Page.Limit)
	if err != nil {
		return nil, "", fmt.Errorf("list the activations: %w", err)
	}
	return items, paging.NextCursor(next, next != ""), nil
}
