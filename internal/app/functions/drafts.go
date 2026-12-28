package functions

import (
	"context"
	"encoding/base64"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// draftIDPrefix starts every draft ID.
const draftIDPrefix = "drf_"

// DraftReceipt is what an upload tells the uploader: the ID of the draft,
// the SHA-256 and size of its canonical bundle, and when it expires.
type DraftReceipt struct {
	DraftID     string
	SHA256      string
	SizeBytes   int
	ExpiresAtMS int64
}

// UploadDraft stores files, each base64 by its path in the bundle, as a new
// draft of fn. The draft can be published until the draft TTL passes.
// Concurrent uploads make distinct drafts.
func (s *Service) UploadDraft(ctx context.Context, fn Live, files map[string]string) (DraftReceipt, error) {
	if len(files) == 0 {
		return DraftReceipt{}, cserrors.New(cserrors.CSValidationFailed, "files are required")
	}
	decoded, err := DecodeFiles(files)
	if err != nil {
		return DraftReceipt{}, cserrors.Wrap(cserrors.CSValidationFailed, "files must be base64", err)
	}
	// Files larger than the cap are refused before what they hold is
	// checked, as an archive upload refuses them while it reads. The bundle
	// is larger than its files, so it is checked again once built.
	contents := 0
	for _, b := range decoded {
		contents += len(b)
	}
	if contents > s.opts.MaxBundleBytes {
		return DraftReceipt{}, cserrors.New(cserrors.CSBundleTooLarge, "bundle too large")
	}
	_, sha, size, err := bundle.BuildCanonical(decoded)
	if err != nil {
		return DraftReceipt{}, cserrors.Wrap(cserrors.CSValidationFailed, err.Error(), err)
	}
	if size > s.opts.MaxBundleBytes {
		return DraftReceipt{}, cserrors.New(cserrors.CSBundleTooLarge, "bundle too large")
	}
	now := s.opts.Now()
	draft := domain.Draft{
		DraftID:     draftIDPrefix + s.opts.NewID(),
		SHA256:      sha,
		Files:       files,
		CreatedAtMS: now.UnixMilli(),
		ExpiresAtMS: now.Add(s.opts.DraftTTL).UnixMilli(),
	}
	id := fn.ID()
	if err := s.store.PutDraft(ctx, id.Tenant, id.Namespace, id.Name, fn.Incarnation(), draft, s.opts.DraftTTL); err != nil {
		return DraftReceipt{}, fmt.Errorf("store the draft: %w", err)
	}
	return DraftReceipt{DraftID: draft.DraftID, SHA256: sha, SizeBytes: size, ExpiresAtMS: draft.ExpiresAtMS}, nil
}

// DecodeFiles decodes the base64 files of a draft by their paths.
func DecodeFiles(files map[string]string) (map[string][]byte, error) {
	decoded := make(map[string][]byte, len(files))
	for name, b64 := range files {
		b, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, fmt.Errorf("file %s: %w", name, err)
		}
		decoded[name] = b
	}
	return decoded, nil
}

// DraftExpired reports whether a draft has crossed its TTL boundary. The
// 24-hour default lives in internal/limits.DefaultDraftTTLSeconds; the value
// used at runtime is whatever cs-control was configured with.
func DraftExpired(d domain.Draft, now time.Time) bool {
	return now.UnixMilli() > d.ExpiresAtMS
}
