package publish

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// loadDraft reads the draft draftID of the function id. A consumed draft
// comes without its files: its publish dropped them, and it stays for the
// draft TTL after it, whatever its own expiry said, so that a repeated
// publish finds it.
func (s *Service) loadDraft(ctx context.Context, id functions.ID, draftID string) (domain.Draft, error) {
	draft, err := s.store.GetDraft(ctx, id.Tenant, id.Namespace, id.Name, draftID)
	if err != nil {
		return domain.Draft{}, fmt.Errorf("read the draft: %w", err)
	}
	return draft, nil
}

// draftFiles refuses a draft that expired, and returns its decoded files.
func (s *Service) draftFiles(draft domain.Draft) (map[string][]byte, error) {
	if functions.DraftExpired(draft, s.opts.Now()) {
		return nil, cserrors.New(cserrors.CSValidationFailed, "draft expired")
	}
	return decodeDraft(draft)
}

// decodeDraft decodes the files of a draft and checks that they are still
// the ones uploaded. The draft's sha256 covers the uploaded file set, so it
// is recomputed before imports add to the files: the publisher must see the
// same sha256 it computed locally.
func decodeDraft(draft domain.Draft) (map[string][]byte, error) {
	files, err := functions.DecodeFiles(draft.Files)
	if err != nil {
		return nil, cserrors.Wrap(cserrors.CSValidationFailed, "invalid draft file encoding", err)
	}
	_, sha, _, err := bundle.BuildCanonical(files)
	if err != nil {
		return nil, cserrors.Wrap(cserrors.CSValidationFailed, err.Error(), err)
	}
	if sha != draft.SHA256 {
		return nil, cserrors.New(cserrors.CSValidationFailed, "sha256 mismatch with draft")
	}
	return files, nil
}
