package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// ReserveVersion advances the function's sequence and binds the number to the
// draft. Numbers are given out in order, but one whose publish is abandoned is
// never used, so versions can have gaps.
func (s *Store) ReserveVersion(ctx context.Context, tenant, namespace, function, draftID string) (int64, error) {
	p := functionPartition(tenant, namespace, function)
	publication := p.row(publicationRow, draftID)
	if version, err := s.getNumber(ctx, publication); err != nil || version > 0 {
		return version, readFailure("publication", err)
	}
	version, err := s.nextVersion(ctx, p)
	if err != nil {
		return 0, err
	}
	reserved, err := s.db.put(ctx, row{key: publication, attrs: map[string]string{attrVersion: number(version)}}, s.db.absent())
	if err != nil {
		return 0, writeFailure("publication", err)
	}
	if reserved {
		return version, nil
	}
	// A concurrent publish of the same draft bound another number first.
	version, err = s.getNumber(ctx, publication)
	return version, readFailure("publication", err)
}

// nextVersion advances the sequence of a function and returns the number it
// gave out. Of concurrent callers, each gets another number.
func (s *Store) nextVersion(ctx context.Context, p partition) (int64, error) {
	key := p.row(sequenceRow)
	for {
		stored, found, err := s.db.get(ctx, key)
		if err != nil {
			return 0, readFailure("version sequence", err)
		}
		cond, last := s.db.absent(), int64(0)
		if found {
			cond = unchanged(stored)
			if last, err = strconv.ParseInt(stored.attrs[attrVersion], 10, 64); err != nil {
				return 0, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode the version sequence", err)
			}
		}
		next := last + 1
		taken, err := s.db.put(ctx, row{key: key, attrs: map[string]string{attrVersion: number(next)}}, cond)
		if err != nil {
			return 0, writeFailure("version sequence", err)
		}
		if taken {
			return next, nil
		}
	}
}

// getNumber reads the version a row holds, or 0 if there is no such row.
func (s *Store) getNumber(ctx context.Context, key rowKey) (int64, error) {
	stored, found, err := s.db.get(ctx, key)
	if err != nil || !found {
		return 0, err
	}
	return strconv.ParseInt(stored.attrs[attrVersion], 10, 64)
}

// PublishVersion writes the content, then the version, then the pointers to
// it. Bundle and SBOM are stored under their digests: a repeated publish
// cannot change those of a version that exists.
//
// The version is written staged, which no reader sees, and confirmed once
// the function is found to be still the one the publication names, and not
// deleted: the confirmation is the moment the publish takes effect. A delete
// of the function that comes after that check lists the staged version with
// the other rows of the function, and removes it before the record of the
// function, so before a function can be created again under the name: the
// confirmation then finds nothing to confirm. A publish that finds the
// function deleted, or created again, stops and leaves the version staged,
// so that the function created again never sees it.
//
// The alias moves the same way. Its row, as it is stored, or staged where
// there is none, is read before that check, and the move writes over it on
// the condition that it is still that row: a delete that comes after the
// check removes it before a function can be created again under the name,
// and the move then writes nothing.
func (s *Store) PublishVersion(ctx context.Context, pub persistence.Publication) error {
	if err := checkPublication(pub); err != nil {
		return err
	}
	version := pub.Version.Version
	p := functionPartition(pub.Tenant, pub.Namespace, pub.Function)
	if err := s.putContent(ctx, p, pub.Bundle, time.Time{}, bundleRow, pub.Version.SHA256); err != nil {
		return writeFailure("version bundle", err)
	}
	sbom := digest(pub.SBOM)
	if err := s.putContent(ctx, p, pub.SBOM, time.Time{}, sbomRow, sbom); err != nil {
		return writeFailure("sbom", err)
	}
	staged, err := s.stageVersion(ctx, p.row(versionRow, number(version)), pub, sbom)
	if err != nil {
		return err
	}
	moved := domain.Alias{Alias: pub.Alias, Version: version, UpdatedAtMS: s.db.now().UnixMilli()}
	var slot row
	if pub.Alias != "" {
		if slot, err = s.aliasSlot(ctx, p.row(aliasRow, pub.Alias), moved); err != nil {
			return err
		}
	}
	if err := s.checkIncarnation(ctx, pub.Tenant, pub.Namespace, pub.Function, pub.Incarnation); err != nil {
		return err
	}
	if err := s.confirmVersion(ctx, staged, pub); err != nil {
		return err
	}
	if _, err := s.db.put(ctx, row{key: p.row(latestRow), attrs: map[string]string{attrVersion: number(version)}}, condition{}); err != nil {
		return writeFailure("latest version", err)
	}
	if pub.Alias == "" {
		return nil
	}
	return s.moveAlias(ctx, slot, moved)
}

// checkPublication refuses a publication without its reserved version, or
// whose bundle is not the one the version names.
func checkPublication(pub persistence.Publication) error {
	if pub.Version.Version <= 0 || pub.DraftID == "" {
		return cserrors.New(cserrors.CSValidationFailed, "a publication needs a draft and its reserved version")
	}
	if digest(pub.Bundle) != pub.Version.SHA256 {
		return cserrors.New(cserrors.CSValidationFailed, "the bundle does not match the sha256 of the version")
	}
	return nil
}

// stageVersion writes the version of pub, staged, where no version of its
// number is, and returns its row. A version of the number that is there
// already must be this publication, which an earlier attempt of it wrote:
// its row is returned as it is, staged or confirmed.
func (s *Store) stageVersion(ctx context.Context, key rowKey, pub persistence.Publication, sbom string) (row, error) {
	doc, err := json.Marshal(pub.Version)
	if err != nil {
		return row{}, err
	}
	attrs := map[string]string{attrDraft: pub.DraftID, attrSBOM: sbom, attrStaged: stagedMark}
	staged, written, err := s.db.putAs(ctx, row{key: key, doc: doc, attrs: attrs}, s.db.absent())
	if err != nil {
		return row{}, writeFailure("version", err)
	}
	if written {
		return staged, nil
	}
	stored, found, err := s.db.get(ctx, key)
	if err != nil {
		return row{}, readFailure("version", err)
	}
	if !found {
		// Only the purge of a deleted function removes a version.
		return row{}, persistence.NotFound("function")
	}
	return stored, samePublication(stored, pub)
}

// checkIncarnation fails with persistence.NotFound("function") unless the
// function is there, is not deleted, and is the one of names: the function
// the request found live, and not one created again under its name.
func (s *Store) checkIncarnation(ctx context.Context, tenant, namespace, function string, of domain.Incarnation) error {
	rec, err := s.GetFunction(ctx, tenant, namespace, function)
	if err != nil {
		return err
	}
	if rec.DeletedAtMS != nil || rec.Incarnation() != of {
		return persistence.NotFound("function")
	}
	return nil
}

// confirmVersion confirms the version that stageVersion returned, on the
// condition that its row is still the one staged; a confirmed one needs
// nothing. When the row is no longer the one staged, another attempt of the
// publish confirmed it, or the purge of the function removed it after
// checkIncarnation: the publish then took no effect, and its function is
// not found.
func (s *Store) confirmVersion(ctx context.Context, staged row, pub persistence.Publication) error {
	if !staged.staged() {
		return nil
	}
	attrs := maps.Clone(staged.attrs)
	delete(attrs, attrStaged)
	confirmed, err := s.db.put(ctx, row{key: staged.key, doc: staged.doc, attrs: attrs}, unchanged(staged))
	if err != nil {
		return writeFailure("version", err)
	}
	if confirmed {
		return nil
	}
	stored, found, err := s.db.get(ctx, staged.key)
	if err != nil {
		return readFailure("version", err)
	}
	if !found || stored.staged() {
		return persistence.NotFound("function")
	}
	return samePublication(stored, pub)
}

// samePublication accepts the row of a version that an earlier attempt of
// this publish wrote. The attempt fixed code and configuration, so others are
// refused.
func samePublication(stored row, pub persistence.Publication) error {
	var existing domain.Version
	if err := json.Unmarshal(stored.doc, &existing); err != nil {
		return cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode version", err)
	}
	wanted, errWanted := json.Marshal(pub.Version.Config)
	have, errHave := json.Marshal(existing.Config)
	if err := errors.Join(errWanted, errHave); err != nil {
		return err
	}
	if stored.attrs[attrDraft] != pub.DraftID || existing.SHA256 != pub.Version.SHA256 || string(wanted) != string(have) {
		return cserrors.New(cserrors.CSIdempotencyConflict, fmt.Sprintf("the draft was already published as version %d with other code or configuration", existing.Version))
	}
	return nil
}

// GetVersion reads a version of a function. A version never changes once it
// is confirmed: it is read from any replica, and from the leader of its row
// only when that replica does not have it yet, or has it staged still.
func (s *Store) GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error) {
	key := functionPartition(tenant, namespace, function).row(versionRow, number(version))
	var rec domain.Version
	r, found, err := s.db.getAt(ctx, key, eventual)
	if err != nil || !found || r.staged() {
		_, err = s.getJSON(ctx, "version", key, &rec)
		return rec, err
	}
	if err := json.Unmarshal(r.doc, &rec); err != nil {
		return domain.Version{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode version", err)
	}
	return rec, nil
}

// GetLatestVersion starts at the pointer and looks past it, for the newest
// version that is confirmed. A newer version may exist because its publish
// stopped before it moved the pointer, or because a slower publish of an
// older one moved it last.
func (s *Store) GetLatestVersion(ctx context.Context, tenant, namespace, function string) (domain.Version, error) {
	p := functionPartition(tenant, namespace, function)
	known, err := s.getNumber(ctx, p.row(latestRow))
	if err != nil {
		return domain.Version{}, readFailure("latest version", err)
	}
	_, high := p.under(versionRow)
	rows, err := s.db.list(ctx, p, p.row(versionRow, number(known)).sort, high, 0)
	if err != nil {
		return domain.Version{}, readFailure("latest version", err)
	}
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i].staged() {
			continue
		}
		var rec domain.Version
		if err := json.Unmarshal(rows[i].doc, &rec); err != nil {
			return domain.Version{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode version", err)
		}
		return rec, nil
	}
	return domain.Version{}, persistence.NotFound("version")
}
