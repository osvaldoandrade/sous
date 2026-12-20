package publish

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// loadDraft reads the draft draftID of the function id, refuses it when it
// was consumed or expired, and returns it with its decoded files.
func (s *Service) loadDraft(ctx context.Context, id functions.ID, draftID string) (domain.Draft, map[string][]byte, error) {
	draft, err := s.store.GetDraft(ctx, id.Tenant, id.Namespace, id.Name, draftID)
	if err != nil {
		return domain.Draft{}, nil, fmt.Errorf("read the draft: %w", err)
	}
	if draft.Consumed {
		return domain.Draft{}, nil, cserrors.New(cserrors.CSValidationFailed, "draft already consumed")
	}
	if functions.DraftExpired(draft, s.opts.Now()) {
		return domain.Draft{}, nil, cserrors.New(cserrors.CSValidationFailed, "draft expired")
	}
	files, err := decodeDraft(draft)
	if err != nil {
		return domain.Draft{}, nil, err
	}
	return draft, files, nil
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
