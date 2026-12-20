package publish

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// candidate is a version that passed every check and is ready to be stored.
type candidate struct {
	id        functions.ID
	draftID   string
	alias     string
	config    domain.VersionConfig
	signature *domain.BundleSignature
	manifest  domain.Manifest
	// files are the uploaded files, which the SBOM describes.
	files  map[string][]byte
	bundle frozenBundle
}

// commit stores a candidate. The draft keeps its version number, so a
// publish that fails from here on can be repeated with the same draft and
// does not create a second version.
func (s *Service) commit(ctx context.Context, c candidate) (Result, error) {
	number, err := s.store.ReserveVersion(ctx, c.id.Tenant, c.id.Namespace, c.id.Name, c.draftID)
	if err != nil {
		return Result{}, fmt.Errorf("reserve the version: %w", err)
	}
	sbomDoc, err := buildSBOM(c, number)
	if err != nil {
		return Result{}, err
	}
	version := domain.Version{
		Version:       number,
		SHA256:        c.bundle.sha,
		Config:        c.config,
		PublishedAtMS: s.opts.Now().UnixMilli(),
		Signature:     c.signature,
	}
	if err := s.store.PublishVersion(ctx, Publication{
		Tenant:    c.id.Tenant,
		Namespace: c.id.Namespace,
		Function:  c.id.Name,
		DraftID:   c.draftID,
		Version:   version,
		Bundle:    c.bundle.bytes,
		SBOM:      sbomDoc,
		Alias:     c.alias,
	}); err != nil {
		return Result{}, fmt.Errorf("publish the version: %w", err)
	}
	if err := s.store.MarkDraftConsumed(ctx, c.id.Tenant, c.id.Namespace, c.id.Name, c.draftID, s.opts.DraftTTL); err != nil {
		return Result{}, fmt.Errorf("mark the draft consumed: %w", err)
	}
	return Result{Version: number, SHA256: version.SHA256, PublishedAtMS: version.PublishedAtMS, DraftID: c.draftID}, nil
}
