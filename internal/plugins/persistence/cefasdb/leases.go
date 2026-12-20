package cefasdb

import (
	"context"
	"time"
)

// attrHolder names whoever holds a lease or a running tick.
const attrHolder = "holder"

// AcquireLease compares expiry times written by other processes with this
// one's clock, so the clocks of an installation must agree to well within the
// lease time.
func (s *Store) AcquireLease(ctx context.Context, name, holder string, ttl time.Duration) (bool, error) {
	mine := map[string]string{attrHolder: holder}
	held, err := s.db.put(ctx, row{key: leases.row(name), attrs: mine, expires: s.db.expiry(ttl)}, s.db.absentOr("holder = :holder", mine))
	return held, writeFailure("lease", err)
}
