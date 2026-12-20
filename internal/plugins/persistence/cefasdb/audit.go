package cefasdb

import (
	"context"
	"math"
	"time"
)

// AppendAuditEvent names the row by the time left until a distant date, because
// CefasDB lists in ascending order only and the history is read newest first.
func (s *Store) AppendAuditEvent(ctx context.Context, tenant, eventID string, at time.Time, event []byte, ttl time.Duration) error {
	key := auditPartition(tenant).row(number(math.MaxInt64-at.UnixMilli()), eventID)
	_, err := s.db.put(ctx, row{key: key, doc: event, expires: s.db.expiry(ttl)}, condition{})
	return writeFailure("audit event", err)
}

// ListAuditEvents reads the newest events of a tenant's history, at most
// limit of them, or all when limit is 0.
func (s *Store) ListAuditEvents(ctx context.Context, tenant string, limit int) ([][]byte, error) {
	p := auditPartition(tenant)
	low, high := p.under()
	rows, err := s.db.list(ctx, p, low, high, limit)
	if err != nil {
		return nil, readFailure("audit history", err)
	}
	events := make([][]byte, len(rows))
	for i, r := range rows {
		events[i] = r.doc
	}
	return events, nil
}
