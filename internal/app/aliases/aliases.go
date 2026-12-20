// Package aliases holds the use cases of the aliases of a function: point
// one at a version and list them. An alias mutation targets a single key;
// readers observe either the version before or the one after, never a torn
// state.
package aliases

import (
	"context"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Store keeps the aliases of functions and reads the versions they point at.
type Store interface {
	GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error)
	SetAlias(ctx context.Context, tenant, namespace, function, alias string, version int64) error
	ListAliases(ctx context.Context, tenant, namespace, function string) ([]domain.Alias, error)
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
		return Target{}, cserrors.Wrap(cserrors.CSValidationName, err.Error(), err)
	}
	return Target{fn: fn, name: name}, nil
}

// Set points the alias t at version, which must be published, and returns
// the alias as it now is.
func (s *Service) Set(ctx context.Context, t Target, version int64) (domain.Alias, error) {
	if version <= 0 {
		return domain.Alias{}, cserrors.New(cserrors.CSValidationFailed, "version must be positive")
	}
	id := t.fn.ID()
	if _, err := s.store.GetVersion(ctx, id.Tenant, id.Namespace, id.Name, version); err != nil {
		return domain.Alias{}, fmt.Errorf("read the version: %w", err)
	}
	if err := s.store.SetAlias(ctx, id.Tenant, id.Namespace, id.Name, t.name, version); err != nil {
		return domain.Alias{}, fmt.Errorf("set the alias: %w", err)
	}
	return domain.Alias{Alias: t.name, Version: version, UpdatedAtMS: s.now().UnixMilli()}, nil
}

// List returns the aliases of the function id.
func (s *Service) List(ctx context.Context, id functions.ID) ([]domain.Alias, error) {
	aliases, err := s.store.ListAliases(ctx, id.Tenant, id.Namespace, id.Name)
	if err != nil {
		return nil, fmt.Errorf("list the aliases: %w", err)
	}
	return aliases, nil
}
