package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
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

// CreateFunction stores the record of a new function, then lists it in the
// index of its tenant. One that exists is persistence.ErrExists, and is
// listed if a create that stopped in between left it out.
func (s *Store) CreateFunction(ctx context.Context, rec domain.Function) error {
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
		if err := s.relistFunction(ctx, rec.Tenant, rec.Namespace, rec.Name); err != nil {
			return err
		}
		return persistence.Exists("function already exists")
	}
	return s.listFunction(ctx, rec)
}

// GetFunction reads the record of a function.
func (s *Store) GetFunction(ctx context.Context, tenant, namespace, function string) (domain.Function, error) {
	var rec domain.Function
	_, err := s.getJSON(ctx, "function", functionPartition(tenant, namespace, function).row(functionRow), &rec)
	return rec, err
}

// SoftDeleteFunction marks a function deleted at deletedAtMS, in its record
// and in the index. One already marked keeps its first mark.
func (s *Store) SoftDeleteFunction(ctx context.Context, tenant, namespace, function string, deletedAtMS int64) error {
	rec, err := s.GetFunction(ctx, tenant, namespace, function)
	if err != nil || rec.DeletedAtMS != nil {
		return err
	}
	rec.DeletedAtMS = &deletedAtMS
	return s.putFunction(ctx, rec)
}

// purgedRows are the rows of a function that PurgeFunction removes, besides
// the record and the pointer to the latest version. The sequence stays, so
// version numbers are never given out twice. Bundles and SBOMs stay too:
// nothing refers to them once the versions are gone, they are stored under
// their digests, so publishing the same code again writes the same rows, and
// listing them would read them whole. Draft files expire with their drafts.
var purgedRows = []string{aliasRow, versionRow, publicationRow, draftRow}

// PurgeFunction removes a function marked deleted. Its record goes last:
// while it is there, deleting again finishes an interrupted purge. The
// versions a publish only staged go with the others, before the record, so
// that a publish that checked the function before its delete finds nothing
// to confirm (PublishVersion).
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
	keys, err := s.purgedKeys(ctx, p)
	if err != nil {
		return err
	}
	if err := s.db.removeAll(ctx, keys); err != nil {
		return writeFailure("rows of a deleted function", err)
	}
	return writeFailure("function record", s.db.remove(ctx, p.row(functionRow), functionIndex(tenant).row(namespace, function)))
}

// purgedKeys lists the keys of the rows of a function that PurgeFunction
// removes before its record.
func (s *Store) purgedKeys(ctx context.Context, p partition) ([]rowKey, error) {
	keys := []rowKey{p.row(latestRow)}
	for _, kind := range purgedRows {
		low, high := p.under(kind)
		rows, err := s.db.list(ctx, p, low, high, 0)
		if err != nil {
			return nil, readFailure(kind+" rows of a deleted function", err)
		}
		for _, r := range rows {
			keys = append(keys, r.key)
		}
	}
	return keys, nil
}
