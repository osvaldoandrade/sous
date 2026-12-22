package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// PublishVersion writes the content, then the version, which is the moment the
// publish takes effect, then the pointers to it. Bundle and SBOM are stored
// under their digests: a repeated publish cannot change those of a version
// that exists.
func (s *Store) PublishVersion(ctx context.Context, pub persistence.Publication) error {
	if err := checkPublication(pub); err != nil {
		return err
	}
	version := pub.Version.Version
	p := functionPartition(pub.Tenant, pub.Namespace, pub.Function)
	doc, err := json.Marshal(pub.Version)
	if err != nil {
		return err
	}
	if err := s.putContent(ctx, p, pub.Bundle, time.Time{}, bundleRow, pub.Version.SHA256); err != nil {
		return writeFailure("version bundle", err)
	}
	sbom := digest(pub.SBOM)
	if err := s.putContent(ctx, p, pub.SBOM, time.Time{}, sbomRow, sbom); err != nil {
		return writeFailure("sbom", err)
	}
	key := p.row(versionRow, number(version))
	published, err := s.db.put(ctx, row{key: key, doc: doc, attrs: map[string]string{attrDraft: pub.DraftID, attrSBOM: sbom}}, s.db.absent())
	if err != nil {
		return writeFailure("version", err)
	}
	if !published {
		if err := s.samePublication(ctx, key, pub); err != nil {
			return err
		}
	}
	if _, err := s.db.put(ctx, row{key: p.row(latestRow), attrs: map[string]string{attrVersion: number(version)}}, condition{}); err != nil {
		return writeFailure("latest version", err)
	}
	if pub.Alias == "" {
		return nil
	}
	return s.SetAlias(ctx, pub.Tenant, pub.Namespace, pub.Function, pub.Alias, version)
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

// samePublication accepts a version that an earlier attempt of this publish
// created. The attempt fixed code and configuration, so others are refused.
func (s *Store) samePublication(ctx context.Context, key rowKey, pub persistence.Publication) error {
	var existing domain.Version
	stored, err := s.getJSON(ctx, "version", key, &existing)
	if err != nil {
		return err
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

// GetVersion reads a version of a function. A version never changes once
// written: it is read from any replica, and from the leader of its row only
// when that replica does not have it yet.
func (s *Store) GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error) {
	key := functionPartition(tenant, namespace, function).row(versionRow, number(version))
	var rec domain.Version
	r, found, err := s.db.getAt(ctx, key, eventual)
	if err != nil || !found {
		_, err = s.getJSON(ctx, "version", key, &rec)
		return rec, err
	}
	if err := json.Unmarshal(r.doc, &rec); err != nil {
		return domain.Version{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode version", err)
	}
	return rec, nil
}

// GetLatestVersion starts at the pointer and looks past it. A newer version may
// exist because its publish stopped before it moved the pointer, or because a
// slower publish of an older one moved it last.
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
	if len(rows) == 0 {
		return domain.Version{}, persistence.NotFound("version")
	}
	var rec domain.Version
	if err := json.Unmarshal(rows[len(rows)-1].doc, &rec); err != nil {
		return domain.Version{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode version", err)
	}
	return rec, nil
}
