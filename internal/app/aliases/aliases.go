// Package aliases holds the use cases of the aliases of a function: point
// one at a version, read, list and delete them. An alias mutation targets a
// single key;
// readers observe either the version before or the one after, never a torn
// state.
package aliases

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Store keeps the aliases of functions and reads the versions they point at.
type Store interface {
	GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error)
	// SetAlias takes effect only on the function of names, live: when it is
	// deleted, or deleted and created again, by then, SetAlias fails with
	// domain.ErrNotFound.
	SetAlias(ctx context.Context, tenant, namespace, function string, of domain.Incarnation, alias string, version int64) error
	GetAlias(ctx context.Context, tenant, namespace, function, alias string) (domain.Alias, error)
	ListAliases(ctx context.Context, tenant, namespace, function string) ([]domain.Alias, error)
	// DeleteAlias fails with domain.ErrNotFound when there is no such alias.
	DeleteAlias(ctx context.Context, tenant, namespace, function, alias string) error
}

// Service runs the use cases of aliases.
type Service struct {
	store Store
	now   func() time.Time
}

// New returns the use cases over store. now tells the time; time.Now when
// nil.
func New(store Store, now func() time.Time) *Service {
	if now == nil {
		now = time.Now
	}
	return &Service{store: store, now: now}
}

// Target is an alias of a live function, with a valid name: what Set
// changes. The function and the name are checked before the rest of the
// request is read.
type Target struct {
	fn   functions.Live
	name string
}

// NewTarget returns the alias name of fn, or CS_VALIDATION_NAME_INVALID when
// name is not a valid alias.
func NewTarget(fn functions.Live, name string) (Target, error) {
	if err := domain.ValidateAlias(name); err != nil {
		return Target{}, cserrors.Wrap(cserrors.CSValidationName, err.Error(), err).
			WithDetails(cserrors.FieldError{Field: "alias", Message: err.Error()})
	}
	return Target{fn: fn, name: name}, nil
}

// Set points the alias t at version, which must be published, and returns
// the alias as it now is.
func (s *Service) Set(ctx context.Context, t Target, version int64) (domain.Alias, error) {
	if version <= 0 {
		return domain.Alias{}, cserrors.New(cserrors.CSValidationFailed, "version must be positive").
			WithDetails(cserrors.FieldError{Field: "version", Message: "must be positive"})
	}
	id := t.fn.ID()
	if _, err := s.store.GetVersion(ctx, id.Tenant, id.Namespace, id.Name, version); err != nil {
		return domain.Alias{}, fmt.Errorf("read the version: %w", err)
	}
	if err := s.store.SetAlias(ctx, id.Tenant, id.Namespace, id.Name, t.fn.Incarnation(), t.name, version); err != nil {
		return domain.Alias{}, fmt.Errorf("set the alias: %w", err)
	}
	return domain.Alias{Alias: t.name, Version: version, UpdatedAtMS: s.now().UnixMilli()}, nil
}

// Get returns the alias t.
func (s *Service) Get(ctx context.Context, t Target) (domain.Alias, error) {
	id := t.fn.ID()
	alias, err := s.store.GetAlias(ctx, id.Tenant, id.Namespace, id.Name, t.name)
	if err != nil {
		return domain.Alias{}, fmt.Errorf("read the alias: %w", err)
	}
	return alias, nil
}

// Delete removes the alias t. One that does not exist is not found. What
// runs the function through it fails as not found from then on.
func (s *Service) Delete(ctx context.Context, t Target) error {
	id := t.fn.ID()
	if err := s.store.DeleteAlias(ctx, id.Tenant, id.Namespace, id.Name, t.name); err != nil {
		return fmt.Errorf("delete the alias: %w", err)
	}
	return nil
}

// List returns a page of the aliases of fn, by name, and the cursor of the
// next page, empty after the last. A function has few aliases: they are
// read whole and cut into pages.
func (s *Service) List(ctx context.Context, fn functions.Live, page paging.Request) ([]domain.Alias, string, error) {
	id := fn.ID()
	aliases, err := s.store.ListAliases(ctx, id.Tenant, id.Namespace, id.Name)
	if err != nil {
		return nil, "", fmt.Errorf("list the aliases: %w", err)
	}
	slices.SortFunc(aliases, func(a, b domain.Alias) int { return strings.Compare(a.Alias, b.Alias) })
	items, next := paging.Slice(aliases, func(a domain.Alias) string { return a.Alias }, page)
	return items, next, nil
}

// Name returns the name of the alias.
func (t Target) Name() string { return t.name }
