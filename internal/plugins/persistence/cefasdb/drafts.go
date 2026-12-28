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

// PutDraft stores the files before the draft that refers to them. The draft
// is written staged, which no read sees, and confirmed once the function is
// found to be still the one of names, as a version is (PublishVersion): a
// delete that comes after that check removes the staged draft before a
// function can be created again under the name, and there is then nothing to
// confirm. Files left without their draft expire as they would with it.
func (s *Store) PutDraft(ctx context.Context, tenant, namespace, function string, of domain.Incarnation, draft domain.Draft, ttl time.Duration) error {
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
	next := row{key: p.row(draftRow, draft.DraftID), doc: doc, expires: expires}
	stage := next
	stage.attrs = map[string]string{attrStaged: stagedMark}
	staged, _, err := s.db.putAs(ctx, stage, condition{})
	if err != nil {
		return writeFailure("draft", err)
	}
	if err := s.checkIncarnation(ctx, tenant, namespace, function, of); err != nil {
		return err
	}
	confirmed, err := s.db.put(ctx, next, unchanged(staged))
	if err != nil {
		return writeFailure("draft", err)
	}
	if !confirmed {
		return persistence.NotFound("function")
	}
	return nil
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
// it again is told apart from a draft that never existed. The mark is
// written over the draft as it was read: a draft that the delete of its
// function removed since stays removed, and is not found.
func (s *Store) MarkDraftConsumed(ctx context.Context, tenant, namespace, function, draftID string, ttl time.Duration) error {
	var draft domain.Draft
	key := functionPartition(tenant, namespace, function).row(draftRow, draftID)
	read, err := s.getJSON(ctx, "draft", key, &draft)
	if err != nil {
		return err
	}
	draft.Consumed = true
	doc, err := json.Marshal(draft)
	if err != nil {
		return cserrors.Wrap(cserrors.CSInternal, "failed to encode draft", err)
	}
	marked, err := s.db.put(ctx, row{key: key, doc: doc, expires: s.db.expiry(ttl)}, unchanged(read))
	if err != nil || marked {
		return writeFailure("draft", err)
	}
	// Another attempt of the publish marked the draft since it was read, or
	// the delete of the function removed it.
	var now domain.Draft
	if _, err := s.getJSON(ctx, "draft", key, &now); err != nil {
		return err
	}
	if !now.Consumed {
		return cserrors.New(cserrors.CSStorageCASFailed, "the draft changed while it was marked consumed")
	}
	return nil
}
