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
// delete has not finished, is CS_ALREADY_EXISTS. A function it creates has a
// generation of its own, so that it is told apart from one that had the name
// before it, even one created in the same millisecond.
func (s *Service) Create(ctx context.Context, spec Spec) (domain.Function, bool, error) {
	if err := (ID{Tenant: spec.Tenant, Namespace: spec.Namespace, Name: spec.Name}).validate(); err != nil {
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
		Generation:  s.opts.NewID(),
	}
	return s.createIdempotent(ctx, rec)
}

// validate refuses a tenant, a namespace or a name that breaks the rule of
// names with CS_VALIDATION_NAME_INVALID, which names the field at fault.
func (id ID) validate() error {
	for _, check := range []struct {
		field string
		err   error
	}{
		{"tenant", domain.ValidateTenant(id.Tenant)},
		{"namespace", domain.ValidateNamespace(id.Namespace)},
		{"name", domain.ValidateFunction(id.Name)},
	} {
		if check.err != nil {
			return cserrors.Wrap(cserrors.CSValidationName, check.err.Error(), check.err).
				WithDetails(cserrors.FieldError{Field: check.field, Message: check.err.Error()})
		}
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
//   - rec already exists with conflicting identity: CS_ALREADY_EXISTS.
//   - rec exists but its delete has not finished: CS_ALREADY_EXISTS.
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
		return domain.Function{}, false, cserrors.Wrap(
			cserrors.CSAlreadyExists,
			"the function is being deleted; delete it again to finish, then create it",
			domain.ErrExists,
		)
	}
	if !identityMatches(existing, rec) {
		return domain.Function{}, false, cserrors.Wrap(
			cserrors.CSAlreadyExists,
			"function already exists with a different runtime, entry, or handler",
			domain.ErrExists,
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
