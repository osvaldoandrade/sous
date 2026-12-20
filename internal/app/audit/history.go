package audit

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Query selects the events of a tenant's history that a read returns, and
// the page of them.
type Query struct {
	// SinceMS keeps the events at or after this Unix time in
	// milliseconds; 0 keeps them all.
	SinceMS int64
	// Actor keeps the events of that actor; empty keeps them all.
	Actor string
	// Action keeps the events of that action; empty keeps them all.
	Action string
	// Page is how many events a read returns at most, and where it starts.
	Page paging.Request
}

// HistoryPage is a page of a tenant's history, newest first.
type HistoryPage struct {
	Events []domain.AuditEvent
	// Next is the cursor of the page after it, or empty after the last.
	Next string
}

// ReadHistory returns the page of a tenant's history that q asks for: the
// events q selects, newest first. Following Next walks every event the
// history keeps once. A page looks at no more than HistoryLimit stored
// events, so it can hold fewer than its limit and still have a Next.
// Callers are expected to enforce tenant scoping before. Without a history
// it returns no events.
func (r *Recorder) ReadHistory(ctx context.Context, tenant string, q Query) (HistoryPage, error) {
	if r.history == nil {
		return HistoryPage{}, nil
	}
	if q.Page.Limit <= 0 {
		q.Page.Limit = paging.DefaultLimit
	}
	filter := domain.AuditFilter{SinceMS: q.SinceMS, Actor: q.Actor, Action: q.Action, Scan: r.historyLimit}
	events, next, err := r.history.ListAuditEvents(ctx, tenant, filter, q.Page.After, q.Page.Limit)
	if err != nil {
		return HistoryPage{}, fmt.Errorf("read the audit history: %w", err)
	}
	return HistoryPage{Events: events, Next: paging.NextCursor(next, next != "")}, nil
}

// HistoryReader reads a tenant's audit history. *Recorder satisfies it.
type HistoryReader interface {
	ReadHistory(ctx context.Context, tenant string, q Query) (HistoryPage, error)
}

// History answers the audit history endpoint: a page of a tenant's events,
// newest first.
type History struct {
	reader HistoryReader
}

// NewHistory returns the History over reader. A nil reader, an installation
// that records no audit history, answers every query with no events.
func NewHistory(reader HistoryReader) *History {
	return &History{reader: reader}
}

// Page returns the page of the tenant's history that q asks for. A since
// before 1970 is CS_VALIDATION_FAILED. The events are never nil.
func (h *History) Page(ctx context.Context, tenant string, q Query) (HistoryPage, error) {
	if tenant == "" {
		return HistoryPage{}, cserrors.New(cserrors.CSValidationFailed, "tenant required")
	}
	if q.SinceMS < 0 {
		return HistoryPage{}, cserrors.New(cserrors.CSValidationFailed, "since: must not be negative")
	}
	page := HistoryPage{}
	if h.reader != nil {
		var err error
		if page, err = h.reader.ReadHistory(ctx, tenant, q); err != nil {
			return HistoryPage{}, err
		}
	}
	if page.Events == nil {
		page.Events = []domain.AuditEvent{}
	}
	return page, nil
}
