package control

// Function lifecycle CRUD semantics for cs-control.
//
// This file groups the helpers that lock the contract between the HTTP
// handlers in main.go and the persistence layer. The behavior here is
// covered by lifecycle_contract_test.go and documented in
// wiki/Reference-Entity-State-Machines.md ("Lifecycle invariants").
//
// Invariants implemented here:
//
//   - Create is idempotent on identical (runtime, entry, handler). A
//     re-create with conflicting attributes returns
//     CS_IDEMPOTENCY_CONFLICT (HTTP 409).
//   - Draft uploads are independent. Concurrent uploads for the same
//     function return distinct draft IDs and each carries its own TTL
//     window (defaulting to limits.DefaultDraftTTLSeconds).
//   - Publish gives each draft one monotonic version number. The version
//     appears together with its bundle and SBOM or not at all, and
//     repeating an interrupted publish completes it (see
//     persistence.Provider).
//   - Alias mutations target a single key; readers observe either the
//     pre or post version, never a torn state.
//   - Delete stops the function on every path and frees its name (see
//     removeFunction). Drafts, publishes and aliases need a function that
//     exists and is not deleted.
//
// Errors raised by this file always use the typed CS_* codes from
// internal/errors so that HTTP status mapping is uniform.

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// functionIdentityMatches returns true when two function records describe
// the same logical function. It is used to make create-function
// idempotent.
func functionIdentityMatches(a, b api.FunctionRecord) bool {
	return a.Tenant == b.Tenant &&
		a.Namespace == b.Namespace &&
		a.Name == b.Name &&
		a.Runtime == b.Runtime &&
		a.Entry == b.Entry &&
		a.Handler == b.Handler
}

// createFunctionIdempotent enforces the "same ref returns same record"
// contract from wiki/Reference-Entity-State-Machines.md.
//
// Outcomes:
//   - rec did not exist: created and (rec, true, nil) is returned.
//   - rec already exists with identical identity: (existing, false, nil).
//   - rec already exists with conflicting identity: returns
//     CS_IDEMPOTENCY_CONFLICT.
//   - rec exists but its delete has not finished: returns
//     CS_IDEMPOTENCY_CONFLICT. Deleting it again finishes the delete, and
//     frees the name.
func createFunctionIdempotent(ctx context.Context, store persistence.Provider, rec api.FunctionRecord) (api.FunctionRecord, bool, error) {
	if err := store.CreateFunction(ctx, rec); err == nil {
		return rec, true, nil
	} else if !errors.Is(err, persistence.ErrExists) {
		return api.FunctionRecord{}, false, err
	}

	existing, err := store.GetFunction(ctx, rec.Tenant, rec.Namespace, rec.Name)
	if err != nil {
		return api.FunctionRecord{}, false, err
	}
	if existing.DeletedAtMS != nil {
		return api.FunctionRecord{}, false, cserrors.New(
			cserrors.CSIdempotencyConflict,
			"the function is being deleted; delete it again to finish, then create it",
		)
	}
	if !functionIdentityMatches(existing, rec) {
		return api.FunctionRecord{}, false, cserrors.New(
			cserrors.CSIdempotencyConflict,
			"function already exists with a different runtime, entry, or handler",
		)
	}
	return existing, false, nil
}

// draftExpired reports whether a draft has crossed its TTL boundary.
// The 24-hour default lives in internal/limits.DefaultDraftTTLSeconds;
// the value used at runtime is whatever cs-control was configured with.
func draftExpired(d api.DraftRecord, now time.Time) bool {
	return now.UnixMilli() > d.ExpiresAtMS
}
