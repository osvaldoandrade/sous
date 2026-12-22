package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// errDraftNotFound is the answer for a draft that never existed or expired.
var errDraftNotFound = cserrors.Wrap(cserrors.CSNotFound, "draft not found or expired", persistence.ErrNotFound)

// PutDraft stores the files before the draft that refers to them.
func (s *Store) PutDraft(ctx context.Context, tenant, namespace, function string, draft domain.Draft, ttl time.Duration) error {
	p := functionPartition(tenant, namespace, function)
	files, err := json.Marshal(draft.Files)
	if err != nil {
		return err
	}
	expires := s.db.expiry(ttl)
	if err := s.putContent(ctx, p, files, expires, draftFilesRow, draft.DraftID); err != nil {
		return writeFailure("draft files", err)
	}
	draft.Files = nil
	doc, err := json.Marshal(draft)
	if err != nil {
		return err
	}
	_, err = s.db.put(ctx, row{key: p.row(draftRow, draft.DraftID), doc: doc, expires: expires}, condition{})
	return writeFailure("draft", err)
}

// GetDraft reads a draft with its files. A consumed draft comes without them.
func (s *Store) GetDraft(ctx context.Context, tenant, namespace, function, draftID string) (domain.Draft, error) {
	p := functionPartition(tenant, namespace, function)
	var draft domain.Draft
	if _, err := s.getJSON(ctx, "draft", p.row(draftRow, draftID), &draft); err != nil {
		if errors.Is(err, persistence.ErrNotFound) {
			return domain.Draft{}, errDraftNotFound
		}
		return domain.Draft{}, err
	}
	// The files are gone before the mark that the draft was published.
	if draft.Consumed {
		return draft, nil
	}
	files, found, err := s.getContent(ctx, p, draftFilesRow, draftID)
	if err != nil {
		return domain.Draft{}, readFailure("draft files", err)
	}
	if !found {
		return domain.Draft{}, errDraftNotFound
	}
	if err := json.Unmarshal(files, &draft.Files); err != nil {
		return domain.Draft{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode draft files", err)
	}
	return draft, nil
}

// MarkDraftConsumed keeps the draft for ttl more, marked, so that publishing
// it again is told apart from a draft that never existed.
func (s *Store) MarkDraftConsumed(ctx context.Context, tenant, namespace, function, draftID string, ttl time.Duration) error {
	var draft domain.Draft
	key := functionPartition(tenant, namespace, function).row(draftRow, draftID)
	if _, err := s.getJSON(ctx, "draft", key, &draft); err != nil {
		return err
	}
	draft.Consumed = true
	return s.putJSON(ctx, "draft", key, draft, ttl)
}
