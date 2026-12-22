package functions

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// ReadStore reads the functions of a tenant and the versions of a function.
// Its List methods return a page from the position after on and the
// position of the page after it, empty after the last. persistence.Provider
// satisfies it.
type ReadStore interface {
	GetFunction(ctx context.Context, tenant, namespace, function string) (domain.Function, error)
	// ListFunctions leaves out the functions whose delete started.
	ListFunctions(ctx context.Context, tenant, namespace, after string, limit int) ([]domain.Function, string, error)
	ListNamespaces(ctx context.Context, tenant, after string, limit int) ([]string, string, error)
	ListVersions(ctx context.Context, tenant, namespace, function, after string, limit int) ([]domain.Version, string, error)
	GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error)
}

// Reads holds the use cases that list the functions of a tenant and read
// their versions. Each list returns a page and the cursor of the next one,
// empty after the last.
type Reads struct {
	store ReadStore
}

// NewReads returns the use cases over store.
func NewReads(store ReadStore) *Reads { return &Reads{store: store} }

// Functions returns a page of the functions of a namespace, by name. A
// function whose delete started is not listed.
func (r *Reads) Functions(ctx context.Context, tenant, namespace string, page paging.Request) ([]domain.Function, string, error) {
	items, next, err := r.store.ListFunctions(ctx, tenant, namespace, page.After, page.Limit)
	if err != nil {
		return nil, "", fmt.Errorf("list the functions: %w", err)
	}
	return items, paging.NextCursor(next, next != ""), nil
}

// Namespaces returns a page of the namespaces of a tenant that hold a
// function, by name.
func (r *Reads) Namespaces(ctx context.Context, tenant string, page paging.Request) ([]string, string, error) {
	items, next, err := r.store.ListNamespaces(ctx, tenant, page.After, page.Limit)
	if err != nil {
		return nil, "", fmt.Errorf("list the namespaces: %w", err)
	}
	return items, paging.NextCursor(next, next != ""), nil
}

// Versions returns a page of the versions of the function id, by number. A
// function that does not exist, or whose delete started, is not found.
func (r *Reads) Versions(ctx context.Context, id ID, page paging.Request) ([]domain.Version, string, error) {
	if err := r.live(ctx, id); err != nil {
		return nil, "", err
	}
	items, next, err := r.store.ListVersions(ctx, id.Tenant, id.Namespace, id.Name, page.After, page.Limit)
	if err != nil {
		return nil, "", fmt.Errorf("list the versions: %w", err)
	}
	return items, paging.NextCursor(next, next != ""), nil
}

// Version returns a version of the function id. A version below 1 is
// CS_VALIDATION_FAILED; a function that does not exist or whose delete
// started, or a version it does not have, is not found.
func (r *Reads) Version(ctx context.Context, id ID, version int64) (domain.Version, error) {
	if version <= 0 {
		return domain.Version{}, cserrors.New(cserrors.CSValidationFailed, "invalid version")
	}
	if err := r.live(ctx, id); err != nil {
		return domain.Version{}, err
	}
	v, err := r.store.GetVersion(ctx, id.Tenant, id.Namespace, id.Name, version)
	if err != nil {
		return domain.Version{}, fmt.Errorf("read the version: %w", err)
	}
	return v, nil
}

// live fails with domain.NotFound("function") unless the function id exists
// and its delete has not started.
func (r *Reads) live(ctx context.Context, id ID) error {
	rec, err := r.store.GetFunction(ctx, id.Tenant, id.Namespace, id.Name)
	if err != nil {
		return fmt.Errorf("read the function: %w", err)
	}
	if rec.DeletedAtMS != nil {
		return domain.NotFound("function")
	}
	return nil
}
