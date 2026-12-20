package functions

import (
	"context"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// The runtime, entry and handler of a function created without them.
const (
	defaultRuntime = domain.RuntimeCSJS
	defaultEntry   = "function.js"
	defaultHandler = "default"
)

// Spec is what a caller asks a function to be created with. Runtime, Entry
// and Handler fall back to the defaults when empty.
type Spec struct {
	Tenant    string
	Namespace string
	Name      string
	Runtime   string
	Entry     string
	Handler   string
}

// Create creates the function spec describes and reports whether it did.
// Creating a function that exists with the same runtime, entry and handler
// returns the stored record and false. One that exists with others, or whose
// delete has not finished, is CS_IDEMPOTENCY_CONFLICT.
func (s *Service) Create(ctx context.Context, spec Spec) (domain.Function, bool, error) {
	if err := validateNames(spec); err != nil {
		return domain.Function{}, false, err
	}
	rec := domain.Function{
		Tenant:      spec.Tenant,
		Namespace:   spec.Namespace,
		Name:        spec.Name,
		Runtime:     orDefault(spec.Runtime, defaultRuntime),
		Entry:       orDefault(spec.Entry, defaultEntry),
		Handler:     orDefault(spec.Handler, defaultHandler),
		CreatedAtMS: s.opts.Now().UnixMilli(),
	}
	return s.createIdempotent(ctx, rec)
}

// validateNames checks the tenant, the namespace and the name of a function
// to be created.
func validateNames(spec Spec) error {
	err := domain.ValidateTenant(spec.Tenant)
	if err == nil {
		err = domain.ValidateNamespace(spec.Namespace)
	}
	if err == nil {
		err = domain.ValidateFunction(spec.Name)
	}
	if err != nil {
		return cserrors.Wrap(cserrors.CSValidationName, err.Error(), err)
	}
	return nil
}

func orDefault(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}

// createIdempotent enforces the "same ref returns same record" contract from
// wiki/Reference-Entity-State-Machines.md.
//
// Outcomes:
//   - rec did not exist: created and (rec, true, nil) is returned.
//   - rec already exists with identical identity: (existing, false, nil).
//   - rec already exists with conflicting identity: CS_IDEMPOTENCY_CONFLICT.
//   - rec exists but its delete has not finished: CS_IDEMPOTENCY_CONFLICT.
//     Deleting it again finishes the delete, and frees the name.
func (s *Service) createIdempotent(ctx context.Context, rec domain.Function) (domain.Function, bool, error) {
	err := s.store.CreateFunction(ctx, rec)
	if err == nil {
		return rec, true, nil
	}
	if !errors.Is(err, domain.ErrExists) {
		return domain.Function{}, false, fmt.Errorf("create the function: %w", err)
	}
	existing, err := s.store.GetFunction(ctx, rec.Tenant, rec.Namespace, rec.Name)
	if err != nil {
		return domain.Function{}, false, fmt.Errorf("read the existing function: %w", err)
	}
	if existing.DeletedAtMS != nil {
		return domain.Function{}, false, cserrors.New(
			cserrors.CSIdempotencyConflict,
			"the function is being deleted; delete it again to finish, then create it",
		)
	}
	if !identityMatches(existing, rec) {
		return domain.Function{}, false, cserrors.New(
			cserrors.CSIdempotencyConflict,
			"function already exists with a different runtime, entry, or handler",
		)
	}
	return existing, false, nil
}

// identityMatches reports whether two function records describe the same
// logical function, which makes create idempotent.
func identityMatches(a, b domain.Function) bool {
	return a.Tenant == b.Tenant &&
		a.Namespace == b.Namespace &&
		a.Name == b.Name &&
		a.Runtime == b.Runtime &&
		a.Entry == b.Entry &&
		a.Handler == b.Handler
}
