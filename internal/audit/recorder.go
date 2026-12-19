package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
)

// HistoryStore keeps the audit history that GET /v1/tenants/{tenant}/audit
// reads. persistence.Provider satisfies it.
type HistoryStore interface {
	AppendAuditEvent(ctx context.Context, tenant, eventID string, at time.Time, event []byte, ttl time.Duration) error
	ListAuditEvents(ctx context.Context, tenant string, limit int) ([][]byte, error)
}

// Logger captures the small slice of internal/observability.Logger
// the Recorder needs to emit SinkLag warnings.
type Logger interface {
	Warn(ctx context.Context, message string)
}

// defaultHistoryLimit is how many of a tenant's latest events the history
// endpoint looks at. The codeQ topic or the webhook is the long-term record.
const defaultHistoryLimit = 1000

// Recorder is what cs-control handlers call after a successful mutation. It
// sends the event to the configured Sink and adds it to the tenant's history.
type Recorder struct {
	sink         Sink
	history      HistoryStore
	logger       Logger
	historyTTL   time.Duration
	historyLimit int
}

// NewRecorder wires a Recorder. A nil sink or history disables that part.
// historyTTL is how long an event stays in the history (7 days when 0), and
// historyLimit how many of the latest ones are read (1000 when 0).
func NewRecorder(sink Sink, history HistoryStore, logger Logger, historyTTL time.Duration, historyLimit int) *Recorder {
	if historyTTL <= 0 {
		historyTTL = 7 * 24 * time.Hour
	}
	if historyLimit <= 0 {
		historyLimit = defaultHistoryLimit
	}
	return &Recorder{
		sink:         sink,
		history:      history,
		logger:       logger,
		historyTTL:   historyTTL,
		historyLimit: historyLimit,
	}
}

// AfterCommit emits the event after a successful control-plane
// mutation. Callers MUST NOT call this before the kv write completes;
// the function name is the load-bearing signal that this is post-
// commit. Returning a non-nil error is informational only — the
// mutation is already durable.
func (r *Recorder) AfterCommit(ctx context.Context, event Event) error {
	if event.EventID == "" {
		event.EventID = "evt_" + uuid.NewString()
	}
	if event.SchemaVersion == "" {
		event.SchemaVersion = SchemaVersion
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	if event.Outcome == "" {
		event.Outcome = OutcomeSuccess
	}
	return r.emit(ctx, event)
}

// EmitFailure is the explicit failure-path counterpart to AfterCommit.
// Use it from handlers that need to record an authz denial or kv
// error as an audit line. The mutation must NOT have committed when
// this is called — the contract is "we tried, here's why we stopped".
func (r *Recorder) EmitFailure(ctx context.Context, event Event) error {
	if event.Outcome == OutcomeSuccess || event.Outcome == "" {
		event.Outcome = OutcomeError
	}
	return r.AfterCommit(ctx, event)
}

func (r *Recorder) emit(ctx context.Context, event Event) error {
	var sinkErr error
	if r.sink != nil {
		sinkErr = r.sink.Emit(ctx, event)
		if sinkErr != nil && r.logger != nil {
			r.logger.Warn(ctx, fmt.Sprintf("audit sink %q emit failed: %v", r.sink.Name(), sinkErr))
		}
	}
	if err := r.recordHistory(ctx, event); err != nil && r.logger != nil {
		r.logger.Warn(ctx, fmt.Sprintf("audit history write failed: %v", err))
	}
	return sinkErr
}

func (r *Recorder) recordHistory(ctx context.Context, event Event) error {
	if r.history == nil {
		return nil
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return r.history.AppendAuditEvent(ctx, event.Tenant, event.EventID, event.Timestamp, raw, r.historyTTL)
}

// ReadHistory returns a tenant's latest events in the order they happened,
// optionally filtered by sinceMS, actor and action, and capped at limit.
// Callers are expected to enforce tenant scoping before.
func (r *Recorder) ReadHistory(ctx context.Context, tenant string, sinceMS int64, actor, action string, limit int) ([]Event, error) {
	if r.history == nil {
		return nil, nil
	}
	if limit <= 0 || limit > r.historyLimit {
		limit = r.historyLimit
	}
	newestFirst, err := r.history.ListAuditEvents(ctx, tenant, r.historyLimit)
	if err != nil {
		return nil, err
	}
	out := []Event{}
	for _, raw := range newestFirst {
		var e Event
		if err := json.Unmarshal(raw, &e); err != nil {
			return nil, fmt.Errorf("decode an audit event: %w", err)
		}
		if sinceMS > 0 && e.Timestamp.UnixMilli() < sinceMS {
			continue
		}
		if actor != "" && e.Actor != actor {
			continue
		}
		if action != "" && e.Action != action {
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
