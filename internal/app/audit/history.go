package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Page sizes of the history endpoint. A query without a limit, or with one
// outside (0, MaxPage], gets DefaultPage events at most; clients wanting
// more page with Query.SinceMS.
const (
	DefaultPage = 100
	MaxPage     = 500
)

// Query selects the events of a tenant's history that a read returns.
type Query struct {
	// SinceMS keeps the events at or after this Unix time in
	// milliseconds; 0 keeps them all.
	SinceMS int64
	// Actor keeps the events of that actor; empty keeps them all.
	Actor string
	// Action keeps the events of that action; empty keeps them all.
	Action string
	// Limit is how many events a read returns at most: the latest ones.
	Limit int
}

// ReadHistory returns a tenant's latest events that q selects, in the order
// they happened. It looks at the latest HistoryLimit events of the tenant,
// and returns at most q.Limit of them, or HistoryLimit when q.Limit is not
// in (0, HistoryLimit]. Callers are expected to enforce tenant scoping
// before. Without a history it returns nil.
func (r *Recorder) ReadHistory(ctx context.Context, tenant string, q Query) ([]domain.AuditEvent, error) {
	if r.history == nil {
		return nil, nil
	}
	limit := q.Limit
	if limit <= 0 || limit > r.historyLimit {
		limit = r.historyLimit
	}
	newestFirst, err := r.history.ListAuditEvents(ctx, tenant, r.historyLimit)
	if err != nil {
		return nil, err
	}
	out := []domain.AuditEvent{}
	for _, raw := range newestFirst {
		var e domain.AuditEvent
		if err := json.Unmarshal(raw, &e); err != nil {
			return nil, fmt.Errorf("decode an audit event: %w", err)
		}
		if !q.selects(e) {
			continue
		}
		out = append(out, e)
		if len(out) == limit {
			break
		}
	}
	slices.Reverse(out)
	return out, nil
}

// selects reports whether the query keeps the event, its limit aside.
func (q Query) selects(e domain.AuditEvent) bool {
	switch {
	case q.SinceMS > 0 && e.Timestamp.UnixMilli() < q.SinceMS:
		return false
	case q.Actor != "" && e.Actor != q.Actor:
		return false
	case q.Action != "" && e.Action != q.Action:
		return false
	default:
		return true
	}
}

// HistoryReader reads a tenant's audit history. *Recorder satisfies it.
type HistoryReader interface {
	ReadHistory(ctx context.Context, tenant string, q Query) ([]domain.AuditEvent, error)
}

// History answers the audit history endpoint: a page of a tenant's latest
// events.
type History struct {
	reader HistoryReader
}

// NewHistory returns the History over reader. A nil reader, an installation
// that records no audit history, answers every query with no events.
func NewHistory(reader HistoryReader) *History {
	return &History{reader: reader}
}

// Page returns the tenant's latest events that q selects, at most a page of
// them: q.Limit when it is in (0, MaxPage], DefaultPage otherwise.
func (h *History) Page(ctx context.Context, tenant string, q Query) ([]domain.AuditEvent, error) {
	if tenant == "" {
		return nil, cserrors.New(cserrors.CSValidationFailed, "tenant required")
	}
	if h.reader == nil {
		return []domain.AuditEvent{}, nil
	}
	if q.Limit <= 0 || q.Limit > MaxPage {
		q.Limit = DefaultPage
	}
	return h.reader.ReadHistory(ctx, tenant, q)
}
