package cefasdb

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// AppendAuditEvent names the row by the time left until a distant date, because
// CefasDB lists in ascending order only and the history is read newest first.
func (s *Store) AppendAuditEvent(ctx context.Context, tenant, eventID string, at time.Time, event []byte, ttl time.Duration) error {
	key := auditPartition(tenant).row(newestFirst(at.UnixMilli(), eventID)...)
	_, err := s.db.put(ctx, row{key: key, doc: event, expires: s.db.expiry(ttl)}, condition{})
	return writeFailure("audit event", err)
}

// ListAuditEvents reads a page of the events of a tenant's history that
// filter selects, newest first. The rows before filter.SinceMS are not read.
func (s *Store) ListAuditEvents(ctx context.Context, tenant string, filter domain.AuditFilter, after string, limit int) ([]domain.AuditEvent, string, error) {
	r := timeSpan(auditPartition(tenant), filter.SinceMS, 0)
	return scanJSON(ctx, s, "audit history", r, after, limit, filter.Scan, filter.Selects)
}
