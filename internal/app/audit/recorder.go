// Package audit holds the use cases of the audit log: recording the changes
// the control plane commits, and reading a tenant's history of them. The
// sinks that carry the events out (stdout, codeQ, webhook) are adapters, in
// internal/audit.
package audit

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Sink receives the events as they happen. The sinks of internal/audit
// satisfy it.
type Sink interface {
	Emit(ctx context.Context, event domain.AuditEvent) error
	// Name is the name of the sink in logs, such as "webhook".
	Name() string
}

// HistoryStore keeps the audit history that GET /v1/tenants/{tenant}/audit
// reads. persistence.Provider satisfies it.
type HistoryStore interface {
	AppendAuditEvent(ctx context.Context, tenant, eventID string, at time.Time, event []byte, ttl time.Duration) error
	// ListAuditEvents returns a page of the events of the tenant that
	// filter selects, newest first: at most limit of them, from the
	// position after on (the newest when empty), and the position of the
	// page after them, empty after the last. It looks at no more than
	// filter.Scan stored events.
	ListAuditEvents(ctx context.Context, tenant string, filter domain.AuditFilter, after string, limit int) (events []domain.AuditEvent, next string, err error)
}

// Logger is where the Recorder warns that an event did not reach the sink
// or the history. *observability.Logger satisfies it.
type Logger interface {
	Warn(ctx context.Context, message string)
}

// Defaults of Options.
const (
	defaultHistoryTTL = 7 * 24 * time.Hour
	// defaultHistoryLimit is how many stored events a page of the history
	// endpoint looks at, at most. The codeQ topic or the webhook is the
	// long-term record.
	defaultHistoryLimit = 1000
)

// Options are the settings of a Recorder. The zero value of each field
// takes its default.
type Options struct {
	// HistoryTTL is how long an event stays in the history: 7 days.
	HistoryTTL time.Duration
	// HistoryLimit is how many stored events a page of the history looks
	// at, at most, to find the ones its query selects: 1000.
	HistoryLimit int
	// Now is the clock that stamps events without a time: time.Now.
	Now func() time.Time
	// NewID names events without an ID: "evt_" and random text.
	NewID func() string
}

// Recorder is what the control plane calls after a successful mutation. It
// sends the event to the configured Sink and adds it to the tenant's
// history.
type Recorder struct {
	sink         Sink
	history      HistoryStore
	logger       Logger
	historyTTL   time.Duration
	historyLimit int
	now          func() time.Time
	newID        func() string
}

// NewRecorder wires a Recorder. A nil sink or history disables that part,
// and a nil logger leaves their failures unlogged.
func NewRecorder(sink Sink, history HistoryStore, logger Logger, opts Options) *Recorder {
	r := &Recorder{
		sink:         sink,
		history:      history,
		logger:       logger,
		historyTTL:   opts.HistoryTTL,
		historyLimit: opts.HistoryLimit,
		now:          opts.Now,
		newID:        opts.NewID,
	}
	if r.historyTTL <= 0 {
		r.historyTTL = defaultHistoryTTL
	}
	if r.historyLimit <= 0 {
		r.historyLimit = defaultHistoryLimit
	}
	if r.now == nil {
		r.now = time.Now
	}
	if r.newID == nil {
		r.newID = func() string { return "evt_" + rand.Text() }
	}
	return r
}

// AfterCommit emits the event after a successful control-plane mutation,
// filling in its ID, schema version, time and outcome when they are
// missing. Callers MUST NOT call this before the kv write completes; the
// function name is the load-bearing signal that this is post-commit.
// Returning a non-nil error is informational only: the mutation is already
// durable.
func (r *Recorder) AfterCommit(ctx context.Context, event domain.AuditEvent) error {
	if event.EventID == "" {
		event.EventID = r.newID()
	}
	if event.SchemaVersion == "" {
		event.SchemaVersion = domain.AuditSchemaVersion
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = r.now().UTC()
	}
	if event.Outcome == "" {
		event.Outcome = domain.AuditSuccess
	}
	return r.emit(ctx, event)
}

// EmitFailure is the explicit failure-path counterpart to AfterCommit.
// Use it to record an authz denial or kv error as an audit line. The
// mutation must NOT have committed when this is called: the contract is
// "we tried, here's why we stopped".
func (r *Recorder) EmitFailure(ctx context.Context, event domain.AuditEvent) error {
	if event.Outcome == domain.AuditSuccess || event.Outcome == "" {
		event.Outcome = domain.AuditError
	}
	return r.AfterCommit(ctx, event)
}

// emit sends the event to the sink and adds it to the history. A failure of
// either is logged; only the sink's is returned.
func (r *Recorder) emit(ctx context.Context, event domain.AuditEvent) error {
	var sinkErr error
	if r.sink != nil {
		sinkErr = r.sink.Emit(ctx, event)
		if sinkErr != nil {
			r.warn(ctx, fmt.Sprintf("audit sink %q emit failed: %v", r.sink.Name(), sinkErr))
		}
	}
	if err := r.recordHistory(ctx, event); err != nil {
		r.warn(ctx, fmt.Sprintf("audit history write failed: %v", err))
	}
	return sinkErr
}

func (r *Recorder) recordHistory(ctx context.Context, event domain.AuditEvent) error {
	if r.history == nil {
		return nil
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return r.history.AppendAuditEvent(ctx, event.Tenant, event.EventID, event.Timestamp, raw, r.historyTTL)
}

func (r *Recorder) warn(ctx context.Context, message string) {
	if r.logger != nil {
		r.logger.Warn(ctx, message)
	}
}
