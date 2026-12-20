package functions

import (
	"context"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// View is a function with its aliases and its latest version, which is nil
// while the function has published none.
type View struct {
	Function      domain.Function
	Aliases       []domain.Alias
	LatestVersion *domain.Version
}

// Read returns the function id with its aliases and latest version. A
// function whose delete has started is not found unless includeDeleted is
// set. It reads up to three records.
func (s *Service) Read(ctx context.Context, id ID, includeDeleted bool) (View, error) {
	rec, err := s.store.GetFunction(ctx, id.Tenant, id.Namespace, id.Name)
	if err != nil {
		return View{}, fmt.Errorf("read the function: %w", err)
	}
	if rec.DeletedAtMS != nil && !includeDeleted {
		return View{}, domain.NotFound("function")
	}
	aliases, err := s.store.ListAliases(ctx, id.Tenant, id.Namespace, id.Name)
	if err != nil {
		return View{}, fmt.Errorf("list the aliases: %w", err)
	}
	latest, err := s.latestVersion(ctx, id)
	if err != nil {
		return View{}, err
	}
	return View{Function: rec, Aliases: aliases, LatestVersion: latest}, nil
}

// latestVersion returns the latest version of a function, or nil when it
// has published none.
func (s *Service) latestVersion(ctx context.Context, id ID) (*domain.Version, error) {
	latest, err := s.store.GetLatestVersion(ctx, id.Tenant, id.Namespace, id.Name)
	switch {
	case err == nil:
		return &latest, nil
	case errors.Is(err, domain.ErrNotFound):
		return nil, nil
	default:
		return nil, fmt.Errorf("read the latest version: %w", err)
	}
}

// SBOM returns the CycloneDX document stored with a version of the function.
// A version below 1 is refused as invalid; one that does not exist is not
// found.
func (s *Service) SBOM(ctx context.Context, id ID, version int64) ([]byte, error) {
	if version <= 0 {
		return nil, cserrors.New(cserrors.CSValidationFailed, "invalid version")
	}
	raw, err := s.store.GetSBOM(ctx, id.Tenant, id.Namespace, id.Name, version)
	if err != nil {
		return nil, fmt.Errorf("read the sbom: %w", err)
	}
	return raw, nil
}
