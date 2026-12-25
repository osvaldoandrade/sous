package publish

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// candidate is a version that passed every check and is ready to be stored.
type candidate struct {
	id functions.ID
	// incarnation is that of the function the publish was given live.
	incarnation domain.Incarnation
	draftID     string
	alias       string
	config      domain.VersionConfig
	signature   *domain.BundleSignature
	manifest    domain.Manifest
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
		Tenant:      c.id.Tenant,
		Namespace:   c.id.Namespace,
		Function:    c.id.Name,
		Incarnation: c.incarnation,
		DraftID:     c.draftID,
		Version:     version,
		Bundle:      c.bundle.bytes,
		SBOM:        sbomDoc,
		Alias:       c.alias,
	}); err != nil {
		return Result{}, fmt.Errorf("publish the version: %w", err)
	}
	if err := s.store.MarkDraftConsumed(ctx, c.id.Tenant, c.id.Namespace, c.id.Name, c.draftID, s.opts.DraftTTL); err != nil {
		return Result{}, fmt.Errorf("mark the draft consumed: %w", err)
	}
	return Result{Version: number, SHA256: version.SHA256, PublishedAtMS: version.PublishedAtMS, DraftID: c.draftID}, nil
}

// published answers a publish of a draft that an earlier publish consumed:
// the version it became. What the request says of the configuration must be
// what the version has, or it is 409 CS_IDEMPOTENCY_CONFLICT; the limits,
// capabilities, durability and sampling it leaves out are those the manifest
// gave. Nothing is stored
// and the alias does not move.
func (s *Service) published(ctx context.Context, id functions.ID, draftID string, cfg domain.VersionConfig) (Result, error) {
	// The draft has its number since its publish: this reads it.
	number, err := s.store.ReserveVersion(ctx, id.Tenant, id.Namespace, id.Name, draftID)
	if err != nil {
		return Result{}, fmt.Errorf("read the version of the draft: %w", err)
	}
	version, err := s.store.GetVersion(ctx, id.Tenant, id.Namespace, id.Name, number)
	if err != nil {
		return Result{}, fmt.Errorf("read the version of the draft: %w", err)
	}
	same, err := sameConfig(asked(version.Config, cfg), normalized(cfg))
	if err != nil {
		return Result{}, err
	}
	if !same {
		return Result{}, cserrors.New(cserrors.CSIdempotencyConflict,
			fmt.Sprintf("the draft was already published as version %d with another configuration", number))
	}
	return Result{Version: number, SHA256: version.SHA256, PublishedAtMS: version.PublishedAtMS, DraftID: draftID, Repeated: true}, nil
}

// asked is the stored configuration as a request that asked for it says it:
// without the limits, capabilities, durability, logs and sampling the request
// left to the manifest.
func asked(stored, req domain.VersionConfig) domain.VersionConfig {
	if req.TimeoutMS == 0 {
		stored.TimeoutMS = 0
	}
	if req.MemoryMB == 0 {
		stored.MemoryMB = 0
	}
	if req.MaxConcurrency == 0 {
		stored.MaxConcurrency = 0
	}
	if req.Capabilities == nil {
		stored.Capabilities = nil
	}
	if req.Durability == "" {
		stored.Durability = ""
	}
	if req.Sampling == nil {
		stored.Sampling = nil
	}
	if req.Logs == "" {
		stored.Logs = ""
	}
	return normalized(stored)
}

// normalized is the configuration with its empty lists and maps left out,
// as storing it may leave them.
func normalized(c domain.VersionConfig) domain.VersionConfig {
	if len(c.Env) == 0 {
		c.Env = nil
	}
	if len(c.Capabilities) == 0 {
		c.Capabilities = nil
	}
	if len(c.Secrets) == 0 {
		c.Secrets = nil
	}
	for _, roles := range []*[]string{&c.Authz.InvokeHTTPRoles, &c.Authz.InvokeScheduleRoles, &c.Authz.InvokeCadenceRoles} {
		if len(*roles) == 0 {
			*roles = nil
		}
	}
	return c
}

// sameConfig reports whether two configurations are the same once stored.
func sameConfig(a, b domain.VersionConfig) (bool, error) {
	ja, errA := json.Marshal(a)
	jb, errB := json.Marshal(b)
	if err := errors.Join(errA, errB); err != nil {
		return false, cserrors.Wrap(cserrors.CSInternal, "cannot compare the configurations", err)
	}
	return bytes.Equal(ja, jb), nil
}
