package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

// failure turns an error of the client into the one Sous reports. Errors that
// already carry a code, such as those of the token, keep it.
func failure(code cserrors.Code, what string, err error) error {
	if err == nil {
		return nil
	}
	var cserr *cserrors.CSError
	if errors.As(err, &cserr) {
		return err
	}
	var refused *tikti.RefusedError
	if errors.As(err, &refused) {
		return cserrors.Wrap(cserrors.CSStorageUnavailable, what+": Tikti refused the CefasDB credential", err)
	}
	rpcCode := status.Code(err)
	switch {
	case rpcCode == codes.Unauthenticated, rpcCode == codes.PermissionDenied:
		return cserrors.Wrap(cserrors.CSStorageUnavailable, what+": CefasDB refused the credential of this installation", err)
	case transient(err), rpcCode == codes.Canceled, errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return cserrors.Wrap(cserrors.CSStorageUnavailable, what, err)
	default:
		return cserrors.Wrap(code, what, err)
	}
}

// readFailure is the failure to read what.
func readFailure(what string, err error) error {
	return failure(cserrors.CSStorageReadFailed, "failed to read "+what, err)
}

// writeFailure is the failure to write what.
func writeFailure(what string, err error) error {
	return failure(cserrors.CSStorageWriteFailed, "failed to write "+what, err)
}

// putJSON stores a record unconditionally.
func (s *Store) putJSON(ctx context.Context, what string, key rowKey, value any, ttl time.Duration) error {
	doc, err := json.Marshal(value)
	if err != nil {
		return cserrors.Wrap(cserrors.CSInternal, "failed to encode "+what, err)
	}
	_, err = s.db.put(ctx, row{key: key, doc: doc, expires: s.db.expiry(ttl)}, condition{})
	return writeFailure(what, err)
}

// putJSONIf stores a record where cond holds of the row stored under its key,
// and reports whether it did.
func (s *Store) putJSONIf(ctx context.Context, what string, key rowKey, value any, cond condition) (bool, error) {
	doc, err := json.Marshal(value)
	if err != nil {
		return false, cserrors.Wrap(cserrors.CSInternal, "failed to encode "+what, err)
	}
	written, err := s.db.put(ctx, row{key: key, doc: doc}, cond)
	return written, writeFailure(what, err)
}

// createJSON stores a record that is not there yet. While one is there it
// stores nothing and fails with persistence.ErrExists: of creates at once,
// one stores.
func (s *Store) createJSON(ctx context.Context, what string, key rowKey, value any) error {
	created, err := s.putJSONIf(ctx, what, key, value, s.db.absent())
	if err != nil || created {
		return err
	}
	return persistence.Exists(what + " already exists")
}

// getJSON reads a record into value and returns its row. A missing one, or
// one only staged, is persistence.NotFound(what).
func (s *Store) getJSON(ctx context.Context, what string, key rowKey, value any) (row, error) {
	r, found, err := s.db.get(ctx, key)
	if err != nil {
		return row{}, readFailure(what, err)
	}
	if !found || r.staged() {
		return row{}, persistence.NotFound(what)
	}
	if err := json.Unmarshal(r.doc, value); err != nil {
		return row{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode "+what, err)
	}
	return r, nil
}

// readAs reads the row of the record at key for a write that replaces the
// record: read is the record as a reader got it before. A record that is not
// there any more, or is not the one that was read because something wrote it
// since, is persistence.NotFound(what).
func readAs[T any](ctx context.Context, s *Store, what string, key rowKey, read T) (row, error) {
	var stored T
	r, err := s.getJSON(ctx, what, key, &stored)
	if err != nil {
		return row{}, err
	}
	// Both were decoded from the stored bytes, so they differ only when the
	// bytes do.
	if !reflect.DeepEqual(stored, read) {
		return row{}, persistence.NotFound(what)
	}
	return r, nil
}

// replaceJSON stores next in place of read, the record at key as a reader
// got it before. When that record is no longer the one stored, because it
// was deleted or written since, it stores nothing and fails with
// persistence.NotFound(what).
func replaceJSON[T any](ctx context.Context, s *Store, what string, key rowKey, read, next T) error {
	stored, err := readAs(ctx, s, what, key, read)
	if err != nil {
		return err
	}
	replaced, err := s.putJSONIf(ctx, what, key, next, unchanged(stored))
	if err != nil || replaced {
		return err
	}
	return persistence.NotFound(what)
}

// removeJSON removes read, the record at key as a reader got it before, and
// returns the row it removed. When that record is no longer the one stored,
// because it was deleted or written since, it removes nothing and fails with
// persistence.NotFound(what). A batch write of CefasDB takes no condition, so
// the record is removed by a conditional put that makes it expire at once:
// every read, every listing and every write that asks for a free name take
// it for gone.
func removeJSON[T any](ctx context.Context, s *Store, what string, key rowKey, read T) (row, error) {
	stored, err := readAs(ctx, s, what, key, read)
	if err != nil {
		return row{}, err
	}
	removed, err := s.db.put(ctx, row{key: key, expires: s.db.now()}, unchanged(stored))
	if err != nil {
		return row{}, writeFailure(what, err)
	}
	if !removed {
		return row{}, persistence.NotFound(what)
	}
	return stored, nil
}

// removeRecord deletes the record at key and the rows of extra, which belong to
// it. A record that is not there, or only staged, is persistence.NotFound(what).
// Two deletes of one record at the same time may both succeed.
func (s *Store) removeRecord(ctx context.Context, what string, key rowKey, extra ...rowKey) error {
	r, found, err := s.db.get(ctx, key)
	if err != nil {
		return readFailure(what, err)
	}
	if !found || r.staged() {
		return persistence.NotFound(what)
	}
	return writeFailure(what, s.db.remove(ctx, append([]rowKey{key}, extra...)...))
}

// listJSON reads the records whose names start with parts. A row only staged
// is not a record yet, and is left out. One that cannot be decoded is reported
// and left out, so that it does not take the others down.
func listJSON[T any](ctx context.Context, s *Store, what string, p partition, parts ...string) ([]T, error) {
	low, high := p.under(parts...)
	rows, err := s.db.list(ctx, p, low, high, 0)
	if err != nil {
		return nil, readFailure(what, err)
	}
	out := make([]T, 0, len(rows))
	for _, r := range rows {
		if r.staged() {
			continue
		}
		var value T
		if err := json.Unmarshal(r.doc, &value); err != nil {
			s.logger.Warn(ctx, fmt.Sprintf("skipped an unreadable record of %s at %s: %v", what, r.key.sort, err))
			continue
		}
		out = append(out, value)
	}
	return out, nil
}
