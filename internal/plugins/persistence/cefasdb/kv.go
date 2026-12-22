package cefasdb

import (
	"context"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// errNoTenant refuses a call on the data of functions that names no tenant.
var errNoTenant = cserrors.New(cserrors.CSValidationFailed, "a tenant is required to reach function data")

// KVGet reads a key that a function of the tenant stored. A missing or
// expired key reads as "".
func (s *Store) KVGet(ctx context.Context, tenant, key string) (string, error) {
	if tenant == "" {
		return "", errNoTenant
	}
	r, _, err := s.db.get(ctx, kvKey(tenant, key))
	return string(r.doc), readFailure("key", err)
}

// KVSet stores a key of the tenant's functions for ttl, or until deleted when
// ttl is not positive.
func (s *Store) KVSet(ctx context.Context, tenant, key, value string, ttl time.Duration) error {
	if tenant == "" {
		return errNoTenant
	}
	_, err := s.db.put(ctx, row{key: kvKey(tenant, key), doc: []byte(value), expires: s.db.expiry(ttl)}, condition{})
	return writeFailure("key", err)
}

// KVDel deletes a key of the tenant's functions.
func (s *Store) KVDel(ctx context.Context, tenant, key string) error {
	if tenant == "" {
		return errNoTenant
	}
	return writeFailure("key", s.db.remove(ctx, kvKey(tenant, key)))
}

// The writes of a key that depend on what it holds (KVIncr, KVSetIf) read
// the row and put the new one on the condition that the row is still the one
// read, or that there is still none: CefasDB v0.9.4 kept such puts under
// contention, and lost updates of UpdateItem and of the conditions of
// TransactWriteItems, which are not used. Of writes at once, one succeeds in
// each round; the others wait a little, read again and try again, at most
// kvWriteAttempts times, and then give up with domain.KVConflict.
const (
	kvWriteAttempts = 64
	kvRetryWait     = 20 * time.Millisecond
)

// KVIncr adds delta to the integer under key, 0 when it has none, and returns
// the sum. ttl, when positive, is how long a key it creates lives; a key that
// has a value keeps its expiry.
func (s *Store) KVIncr(ctx context.Context, tenant, key string, delta int64, ttl time.Duration) (int64, error) {
	if tenant == "" {
		return 0, errNoTenant
	}
	var sum int64
	err := s.writeKey(ctx, kvKey(tenant, key), func(stored row, found bool) (row, bool, error) {
		next, err := domain.KVIncrement(string(stored.doc), found, delta)
		if err != nil {
			return row{}, false, err
		}
		sum = next
		expires := stored.expires
		if !found {
			expires = s.db.expiry(ttl)
		}
		return row{doc: []byte(strconv.FormatInt(next, 10)), expires: expires}, true, nil
	})
	return sum, err
}

// KVSetIf stores value under key, for ttl when it is positive, when cond
// holds of what the key holds, and reports whether it wrote.
func (s *Store) KVSetIf(ctx context.Context, tenant, key, value string, cond domain.KVCondition, ttl time.Duration) (bool, error) {
	if tenant == "" {
		return false, errNoTenant
	}
	if err := cond.Validate(); err != nil {
		return false, err
	}
	next := row{key: kvKey(tenant, key), doc: []byte(value), expires: s.db.expiry(ttl)}
	if cond.Absent {
		// The common case, a key nobody holds, takes one write.
		written, err := s.db.put(ctx, next, s.db.absent())
		if err != nil || written {
			return written, writeFailure("key", err)
		}
	}
	holds := false
	err := s.writeKey(ctx, next.key, func(stored row, found bool) (row, bool, error) {
		holds = cond.Holds(string(stored.doc), found)
		return next, holds, nil
	})
	return holds && err == nil, err
}

// writeKey writes the row that change makes of what key holds, on the
// condition that key still holds it, until a write succeeds or change
// writes nothing. change gets the row stored under key and whether it holds
// a value: one that is not empty, and has not expired.
func (s *Store) writeKey(ctx context.Context, key rowKey, change func(stored row, found bool) (next row, write bool, err error)) error {
	for attempt := range kvWriteAttempts {
		if attempt > 0 {
			if err := pause(ctx, kvRetryWait); err != nil {
				return writeFailure("key", err)
			}
		}
		stored, exists, err := s.db.get(ctx, key)
		if err != nil {
			return readFailure("key", err)
		}
		next, write, err := change(stored, exists && len(stored.doc) > 0)
		if err != nil || !write {
			return err
		}
		next.key = key
		cond := s.db.absent()
		if exists {
			cond = unchanged(stored)
		}
		written, err := s.db.put(ctx, next, cond)
		if err != nil {
			return writeFailure("key", err)
		}
		if written {
			return nil
		}
	}
	return domain.KVConflict()
}

// pause waits a random time up to most, so that writes that lost to one
// another do not meet again, or until ctx ends.
func pause(ctx context.Context, most time.Duration) error {
	timer := time.NewTimer(rand.N(most) + time.Millisecond) //nolint:gosec // G404: a wait between attempts, not a secret
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
