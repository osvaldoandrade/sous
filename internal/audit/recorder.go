package audit

import (
	"time"

	"github.com/google/uuid"

	appaudit "github.com/osvaldoandrade/sous/internal/app/audit"
)

// HistoryStore keeps the audit history that GET /v1/tenants/{tenant}/audit
// reads. persistence.Provider satisfies it.
type HistoryStore = appaudit.HistoryStore

// Logger captures the small slice of internal/observability.Logger
// the Recorder needs to emit SinkLag warnings.
type Logger = appaudit.Logger

// Recorder is what cs-control handlers call after a successful mutation. It
// sends the event to the configured Sink and adds it to the tenant's history.
type Recorder = appaudit.Recorder

// NewRecorder wires a Recorder that names its events evt_<uuid> and stamps
// them with the wall clock. A nil sink or history disables that part.
// historyTTL is how long an event stays in the history (7 days when 0), and
// historyLimit how many stored events a page of the history looks at, at
// most (1000 when 0).
func NewRecorder(sink Sink, history HistoryStore, logger Logger, historyTTL time.Duration, historyLimit int) *Recorder {
	return appaudit.NewRecorder(sink, history, logger, appaudit.Options{
		HistoryTTL:   historyTTL,
		HistoryLimit: historyLimit,
		Now:          time.Now,
		NewID:        func() string { return "evt_" + uuid.NewString() },
	})
}
