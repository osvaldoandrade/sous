package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// Idempotency returns the store of answers to requests with an
// Idempotency-Key, shared by every gateway.
func (s *Store) Idempotency() idempotency.Store { return reservations{s} }

// reservations implements idempotency.Store with one row per key.
type reservations struct{ *Store }

// reservationKey is the row of the record of an Idempotency-Key.
func reservationKey(key string) rowKey {
	return newPartition(activationsTable, "idempotency", key).row("reservation")
}

// Reserve writes the record of key where none lives, or returns the one that
// does. A record of another body is idempotency.ErrConflict.
func (s reservations) Reserve(ctx context.Context, key, activationID, fingerprint string, ttl time.Duration) (idempotency.Reserved, error) {
	now := s.db.now()
	rec := idempotency.Record{ActivationID: activationID, BodyFingerprint: fingerprint, CreatedAt: now, ExpiresAt: now.Add(ttl)}
	for {
		created, err := s.write(ctx, key, rec, s.db.absent())
		if err != nil {
			return idempotency.Reserved{}, err
		}
		if created {
			return idempotency.Reserved{Created: true, Record: rec}, nil
		}
		existing, _, err := s.read(ctx, key)
		if errors.Is(err, persistence.ErrNotFound) {
			continue // it expired in between
		}
		if err != nil {
			return idempotency.Reserved{}, err
		}
		if existing.BodyFingerprint != fingerprint {
			return idempotency.Reserved{Record: existing}, idempotency.ErrConflict
		}
		return idempotency.Reserved{Record: existing}, nil
	}
}

// Start writes a new record held by its run only where none lives, and takes
// over a live one only if it is still the row that was read: of the callers
// that find the same record free, one write succeeds.
func (s reservations) Start(ctx context.Context, key, activationID, fingerprint string, ttl, runFor time.Duration) (idempotency.Started, error) {
	for {
		now := s.db.now()
		fresh := idempotency.Record{ActivationID: activationID, BodyFingerprint: fingerprint, CreatedAt: now, ExpiresAt: now.Add(ttl)}.Hold(now.Add(runFor))
		created, err := s.write(ctx, key, fresh, s.db.absent())
		if err != nil {
			return idempotency.Started{}, err
		}
		if created {
			return idempotency.Started{Run: true, Record: fresh}, nil
		}
		existing, stored, err := s.read(ctx, key)
		if errors.Is(err, persistence.ErrNotFound) {
			continue // it expired in between
		}
		if err != nil {
			return idempotency.Started{}, err
		}
		if existing.BodyFingerprint != fingerprint {
			return idempotency.Started{Record: existing}, idempotency.ErrConflict
		}
		if existing.Terminal || existing.Running(now) {
			return idempotency.Started{Record: existing}, nil
		}
		// No run holds the record: the last one released it or stopped.
		held := existing.Hold(now.Add(runFor))
		taken, err := s.write(ctx, key, held, unchanged(stored))
		if err != nil {
			return idempotency.Started{}, err
		}
		if taken {
			return idempotency.Started{Run: true, Record: held}, nil
		}
		// Another caller changed the record in between: look at it again.
	}
}

// Release frees a record that runner holds and has not answered, so that the
// next request with its key runs.
func (s reservations) Release(ctx context.Context, key, runner string) error {
	rec, stored, err := s.read(ctx, key)
	if errors.Is(err, persistence.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if rec.Terminal || rec.Runner != runner {
		return nil
	}
	// A record that changed in between is no longer this run's to release.
	_, err = s.write(ctx, key, rec.Released(), unchanged(stored))
	return err
}

// Commit stores the answer to the request of key.
func (s reservations) Commit(ctx context.Context, key, fingerprint string, result []byte, errMsg string) error {
	rec, stored, err := s.read(ctx, key)
	if err != nil {
		return err
	}
	if rec.BodyFingerprint != fingerprint {
		return idempotency.ErrConflict
	}
	rec.Result, rec.Err, rec.Terminal = result, errMsg, true
	committed, err := s.write(ctx, key, rec, unchanged(stored))
	if err == nil && !committed {
		// A concurrent request with the same key and body answered first.
		return nil
	}
	return err
}

// Get reads the record of key. The second result is false when it cannot.
func (s reservations) Get(ctx context.Context, key string) (idempotency.Record, bool) {
	rec, _, err := s.read(ctx, key)
	return rec, err == nil
}

// read returns the record of key and the row that holds it.
func (s reservations) read(ctx context.Context, key string) (idempotency.Record, row, error) {
	var rec idempotency.Record
	stored, err := s.getJSON(ctx, "idempotency record", reservationKey(key), &rec)
	return rec, stored, err
}

// write stores the record of key if cond holds, until the record expires.
func (s reservations) write(ctx context.Context, key string, rec idempotency.Record, cond condition) (bool, error) {
	doc, err := json.Marshal(rec)
	if err != nil {
		return false, fmt.Errorf("encode idempotency record: %w", err)
	}
	done, err := s.db.put(ctx, row{key: reservationKey(key), doc: doc, expires: rec.ExpiresAt}, cond)
	return done, writeFailure("idempotency record", err)
}
