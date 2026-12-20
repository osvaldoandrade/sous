package cefasdb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// Rows of a function's partition.
const (
	functionRow = "function"
	// sequenceRow holds the last version number given out.
	sequenceRow = "sequence"
	// latestRow points at a recent version. It only says where to start
	// looking for the latest one.
	latestRow      = "latest"
	versionRow     = "version"     // version/<number>
	publicationRow = "publication" // publication/<draft>: the number reserved for it
	aliasRow       = "alias"       // alias/<name>
	bundleRow      = "bundle"      // bundle/<sha256>/<chunk>
	sbomRow        = "sbom"        // sbom/<sha256>/<chunk>
	draftRow       = "draft"       // draft/<id>
	draftFilesRow  = "draft-files" // draft-files/<id>/<chunk>
)

const (
	attrVersion = "version"
	attrDraft   = "draft"
	attrSBOM    = "sbom"
	attrChunks  = "chunks"
)

func (s *Store) CreateFunction(ctx context.Context, rec api.FunctionRecord) error {
	doc, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	key := functionPartition(rec.Tenant, rec.Namespace, rec.Name).row(functionRow)
	created, err := s.db.put(ctx, row{key: key, doc: doc}, s.db.absent())
	if err != nil {
		return writeFailure("function record", err)
	}
	if !created {
		return persistence.Exists("function already exists")
	}
	return nil
}

func (s *Store) GetFunction(ctx context.Context, tenant, namespace, function string) (api.FunctionRecord, error) {
	var rec api.FunctionRecord
	_, err := s.getJSON(ctx, "function", functionPartition(tenant, namespace, function).row(functionRow), &rec)
	return rec, err
}

func (s *Store) SoftDeleteFunction(ctx context.Context, tenant, namespace, function string, deletedAtMS int64) error {
	rec, err := s.GetFunction(ctx, tenant, namespace, function)
	if err != nil || rec.DeletedAtMS != nil {
		return err
	}
	rec.DeletedAtMS = &deletedAtMS
	return s.putJSON(ctx, "function record", functionPartition(tenant, namespace, function).row(functionRow), rec, 0)
}

// purgedRows are the rows of a function that PurgeFunction removes, besides
// the record and the pointer to the latest version. The sequence stays, so
// version numbers are never given out twice. Bundles and SBOMs stay too:
// nothing refers to them once the versions are gone, they are stored under
// their digests, so publishing the same code again writes the same rows, and
// listing them would read them whole. Draft files expire with their drafts.
var purgedRows = []string{aliasRow, versionRow, publicationRow, draftRow}

// PurgeFunction removes a function marked deleted. Its record goes last:
// while it is there, deleting again finishes an interrupted purge.
func (s *Store) PurgeFunction(ctx context.Context, tenant, namespace, function string) error {
	rec, err := s.GetFunction(ctx, tenant, namespace, function)
	if errors.Is(err, persistence.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if rec.DeletedAtMS == nil {
		return fmt.Errorf("purge the function %s/%s/%s: it is not marked deleted", tenant, namespace, function)
	}
	p := functionPartition(tenant, namespace, function)
	keys := []rowKey{p.row(latestRow)}
	for _, kind := range purgedRows {
		low, high := p.under(kind)
		rows, err := s.db.list(ctx, p, low, high, 0)
		if err != nil {
			return readFailure(kind+" rows of a deleted function", err)
		}
		for _, r := range rows {
			keys = append(keys, r.key)
		}
	}
	if err := s.db.removeAll(ctx, keys); err != nil {
		return writeFailure("rows of a deleted function", err)
	}
	return writeFailure("function record", s.db.remove(ctx, p.row(functionRow)))
}

// PutDraft stores the files before the draft that refers to them.
func (s *Store) PutDraft(ctx context.Context, tenant, namespace, function string, draft api.DraftRecord, ttl time.Duration) error {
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

func (s *Store) GetDraft(ctx context.Context, tenant, namespace, function, draftID string) (api.DraftRecord, error) {
	p := functionPartition(tenant, namespace, function)
	var draft api.DraftRecord
	if _, err := s.getJSON(ctx, "draft", p.row(draftRow, draftID), &draft); err != nil {
		if errors.Is(err, persistence.ErrNotFound) {
			return api.DraftRecord{}, errDraftNotFound
		}
		return api.DraftRecord{}, err
	}
	// The files are gone before the mark that the draft was published.
	if draft.Consumed {
		return draft, nil
	}
	files, found, err := s.getContent(ctx, p, draftFilesRow, draftID)
	if err != nil {
		return api.DraftRecord{}, readFailure("draft files", err)
	}
	if !found {
		return api.DraftRecord{}, errDraftNotFound
	}
	if err := json.Unmarshal(files, &draft.Files); err != nil {
		return api.DraftRecord{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode draft files", err)
	}
	return draft, nil
}

// errDraftNotFound is the answer for a draft that never existed or expired.
var errDraftNotFound = cserrors.Wrap(cserrors.CSNotFound, "draft not found or expired", persistence.ErrNotFound)

// MarkDraftConsumed keeps the draft for ttl more, marked, so that publishing
// it again is told apart from a draft that never existed.
func (s *Store) MarkDraftConsumed(ctx context.Context, tenant, namespace, function, draftID string, ttl time.Duration) error {
	var draft api.DraftRecord
	key := functionPartition(tenant, namespace, function).row(draftRow, draftID)
	if _, err := s.getJSON(ctx, "draft", key, &draft); err != nil {
		return err
	}
	draft.Consumed = true
	return s.putJSON(ctx, "draft", key, draft, ttl)
}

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
	version := pub.Version.Version
	if version <= 0 || pub.DraftID == "" {
		return cserrors.New(cserrors.CSValidationFailed, "a publication needs a draft and its reserved version")
	}
	if digest(pub.Bundle) != pub.Version.SHA256 {
		return cserrors.New(cserrors.CSValidationFailed, "the bundle does not match the sha256 of the version")
	}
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

// samePublication accepts a version that an earlier attempt of this publish
// created. The attempt fixed code and configuration, so others are refused.
func (s *Store) samePublication(ctx context.Context, key rowKey, pub persistence.Publication) error {
	var existing api.VersionRecord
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

func (s *Store) GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (api.VersionRecord, error) {
	var rec api.VersionRecord
	_, err := s.getJSON(ctx, "version", functionPartition(tenant, namespace, function).row(versionRow, number(version)), &rec)
	return rec, err
}

func (s *Store) GetBundle(ctx context.Context, tenant, namespace, function, sha string) ([]byte, error) {
	bundle, found, err := s.getContent(ctx, functionPartition(tenant, namespace, function), bundleRow, sha)
	if err != nil {
		return nil, readFailure("version bundle", err)
	}
	if !found {
		return nil, cserrors.Wrap(cserrors.CSStorageReadFailed, "the bundle of the version is missing", persistence.ErrNotFound)
	}
	return bundle, nil
}

// GetLatestVersion starts at the pointer and looks past it. A newer version may
// exist because its publish stopped before it moved the pointer, or because a
// slower publish of an older one moved it last.
func (s *Store) GetLatestVersion(ctx context.Context, tenant, namespace, function string) (api.VersionRecord, error) {
	p := functionPartition(tenant, namespace, function)
	known, err := s.getNumber(ctx, p.row(latestRow))
	if err != nil {
		return api.VersionRecord{}, readFailure("latest version", err)
	}
	_, high := p.under(versionRow)
	rows, err := s.db.list(ctx, p, p.row(versionRow, number(known)).sort, high, 0)
	if err != nil {
		return api.VersionRecord{}, readFailure("latest version", err)
	}
	if len(rows) == 0 {
		return api.VersionRecord{}, persistence.NotFound("version")
	}
	var rec api.VersionRecord
	if err := json.Unmarshal(rows[len(rows)-1].doc, &rec); err != nil {
		return api.VersionRecord{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode version", err)
	}
	return rec, nil
}

func (s *Store) GetSBOM(ctx context.Context, tenant, namespace, function string, version int64) ([]byte, error) {
	p := functionPartition(tenant, namespace, function)
	stored, found, err := s.db.get(ctx, p.row(versionRow, number(version)))
	if err != nil {
		return nil, readFailure("version", err)
	}
	if !found {
		return nil, persistence.NotFound("sbom")
	}
	sbom, found, err := s.getContent(ctx, p, sbomRow, stored.attrs[attrSBOM])
	if err != nil {
		return nil, readFailure("sbom", err)
	}
	if !found {
		return nil, persistence.NotFound("sbom")
	}
	return sbom, nil
}

func (s *Store) SetAlias(ctx context.Context, tenant, namespace, function, alias string, version int64) error {
	rec := api.AliasRecord{Alias: alias, Version: version, UpdatedAtMS: s.db.now().UnixMilli()}
	return s.putJSON(ctx, "alias", functionPartition(tenant, namespace, function).row(aliasRow, alias), rec, 0)
}

func (s *Store) GetAlias(ctx context.Context, tenant, namespace, function, alias string) (api.AliasRecord, error) {
	var rec api.AliasRecord
	_, err := s.getJSON(ctx, "alias", functionPartition(tenant, namespace, function).row(aliasRow, alias), &rec)
	return rec, err
}

func (s *Store) ListAliases(ctx context.Context, tenant, namespace, function string) ([]api.AliasRecord, error) {
	return listJSON[api.AliasRecord](ctx, s, "aliases", functionPartition(tenant, namespace, function), aliasRow)
}

func (s *Store) ResolveVersion(ctx context.Context, tenant, namespace, function, alias string, version int64) (int64, error) {
	if version > 0 {
		return version, nil
	}
	if alias == "" {
		return 0, cserrors.New(cserrors.CSValidationFailed, "either alias or version must be set")
	}
	rec, err := s.GetAlias(ctx, tenant, namespace, function, alias)
	if err != nil {
		return 0, err
	}
	return rec.Version, nil
}

func digest(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// putContent stores content of any size as a series of rows. Every row says
// how many there are, so a reader notices a missing one.
func (s *Store) putContent(ctx context.Context, p partition, content []byte, expires time.Time, name ...string) error {
	chunks := max(1, (len(content)+chunkBytes-1)/chunkBytes)
	for i := 0; i < chunks; i++ {
		part := content[i*chunkBytes : min(len(content), (i+1)*chunkBytes)]
		r := row{
			key:     p.row(append(append([]string(nil), name...), number(int64(i)))...),
			doc:     part,
			attrs:   map[string]string{attrChunks: strconv.Itoa(chunks)},
			expires: expires,
		}
		if _, err := s.db.put(ctx, r, condition{}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) getContent(ctx context.Context, p partition, name ...string) ([]byte, bool, error) {
	low, high := p.under(name...)
	rows, err := s.db.list(ctx, p, low, high, 0)
	if err != nil || len(rows) == 0 {
		return nil, false, err
	}
	var content []byte
	for _, r := range rows {
		content = append(content, r.doc...)
	}
	if want := rows[0].attrs[attrChunks]; want != strconv.Itoa(len(rows)) {
		return nil, false, cserrors.New(cserrors.CSStorageReadFailed, fmt.Sprintf("%d of %s parts of %s are stored", len(rows), want, name[0]))
	}
	return content, true, nil
}
