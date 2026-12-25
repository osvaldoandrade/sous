package cefasdb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// GetBundle reads the bundle of a function stored under its digest.
func (s *Store) GetBundle(ctx context.Context, tenant, namespace, function, sha string) ([]byte, error) {
	bundle, found, err := s.getSettledContent(ctx, functionPartition(tenant, namespace, function), bundleRow, sha)
	if err != nil {
		return nil, readFailure("version bundle", err)
	}
	if !found {
		return nil, cserrors.Wrap(cserrors.CSStorageReadFailed, "the bundle of the version is missing", persistence.ErrNotFound)
	}
	return bundle, nil
}

// GetSBOM reads the SBOM of a version, which the version names by digest. A
// version only staged has none yet.
func (s *Store) GetSBOM(ctx context.Context, tenant, namespace, function string, version int64) ([]byte, error) {
	p := functionPartition(tenant, namespace, function)
	stored, found, err := s.db.get(ctx, p.row(versionRow, number(version)))
	if err != nil {
		return nil, readFailure("version", err)
	}
	if !found || stored.staged() {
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

// digest returns the hex SHA-256 of content, which names it in storage.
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

// getContent reads content that putContent stored under name. The second
// result is false when there is none.
func (s *Store) getContent(ctx context.Context, p partition, name ...string) ([]byte, bool, error) {
	low, high := p.under(name...)
	rows, err := s.db.list(ctx, p, low, high, 0)
	if err != nil || len(rows) == 0 {
		return nil, false, err
	}
	return joinParts(rows, name[0])
}

// getSettledContent is getContent for content that never changes once
// stored, such as what a digest names: it is read from any replica, and from
// the leader of the rows when that replica lacks a part of it.
func (s *Store) getSettledContent(ctx context.Context, p partition, name ...string) ([]byte, bool, error) {
	low, high := p.under(name...)
	rows, err := s.db.listAt(ctx, p, low, high, 0, eventual)
	if err == nil && (len(rows) == 0 || rows[0].attrs[attrChunks] != strconv.Itoa(len(rows))) {
		rows, err = s.db.list(ctx, p, low, high, 0)
	}
	if err != nil || len(rows) == 0 {
		return nil, false, err
	}
	return joinParts(rows, name[0])
}

// joinParts returns the content of the rows of what, which must be all its parts.
func joinParts(rows []row, what string) ([]byte, bool, error) {
	var content []byte
	for _, r := range rows {
		content = append(content, r.doc...)
	}
	if want := rows[0].attrs[attrChunks]; want != strconv.Itoa(len(rows)) {
		return nil, false, cserrors.New(cserrors.CSStorageReadFailed, fmt.Sprintf("%d of %s parts of %s are stored", len(rows), want, what))
	}
	return content, true, nil
}
