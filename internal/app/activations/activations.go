// Package activations is the use case of reading activations: the record of
// one, its log page by page, and the tree of the activations it started.
package activations

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// LogPage is a part of the log of an activation, as the store keeps it.
type LogPage struct {
	Lines []string
	// Next is the offset of the line after the page.
	Next int64
	// Truncated says that the log reached the size limit and was cut.
	Truncated bool
	// End says that the log is complete, which it is once its activation
	// finished, and the page reaches its last line.
	End bool
}

// Store reads the records of activations, their logs, and the activations
// each one started.
type Store interface {
	GetActivation(ctx context.Context, tenant, activationID string) (domain.Activation, error)
	ListLogs(ctx context.Context, tenant, activationID string, offset, limit int64) (LogPage, error)
	GetActivationChildren(ctx context.Context, tenant, parentID string) ([]string, error)
}

// The size of a page of a log: DefaultLogLimit lines unless the reader asks
// for 1 to MaxLogLimit. A reader that wants more follows the pages.
const (
	DefaultLogLimit int64 = 100
	MaxLogLimit     int64 = 500
)

// Service reads activations.
type Service struct {
	store   Store
	watcher Watcher
	// pollMin and pollMax bound the waits between the reads of Await, and
	// logPollMin and logPollMax those of AwaitLogs.
	pollMin, pollMax       time.Duration
	logPollMin, logPollMax time.Duration
}

// Option changes how the Service reads.
type Option func(*Service)

// WithWatcher lets Await learn from w that an activation finished, sooner
// than its next read of the record would.
func WithWatcher(w Watcher) Option { return func(s *Service) { s.watcher = w } }

// WithPolling sets the first wait of Await between two reads of a record,
// which doubles up to maxWait, instead of PollMin and PollMax.
func WithPolling(first, maxWait time.Duration) Option {
	return func(s *Service) { s.pollMin, s.pollMax = first, maxWait }
}

// New returns the service over store.
func New(store Store, opts ...Option) *Service {
	s := &Service{store: store, watcher: (*Hub)(nil), pollMin: PollMin, pollMax: PollMax, logPollMin: LogPollMin, logPollMax: LogPollMax}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Get returns the record of an activation. One that expired a while ago is
// CS_ACTIVATION_TTL_EXPIRED; one that never was, not found.
func (s *Service) Get(ctx context.Context, tenant, activationID string) (domain.Activation, error) {
	return s.store.GetActivation(ctx, tenant, activationID)
}

// Logs is a page of the log of an activation.
type Logs struct {
	Lines []string
	// First is the offset of the first line of the page.
	First int64
	// Next is the offset of the line after the page.
	Next int64
	// More says that the page is full: the log may go on after it.
	More bool
	// Truncated says that the log reached the size limit and was cut.
	Truncated bool
	// EOF says that there is no more to read: the log is complete and the
	// page reaches its end. A log is complete once its activation finished;
	// until then a reader that follows it asks again.
	EOF bool
}

// LogLimit returns the size of the page a reader asking for limit lines
// gets.
func LogLimit(limit int64) int64 {
	if limit > 0 && limit <= MaxLogLimit {
		return limit
	}
	return DefaultLogLimit
}

// Logs returns the page of the log of an activation that starts at offset,
// of the size LogLimit gives limit.
func (s *Service) Logs(ctx context.Context, tenant, activationID string, offset, limit int64) (Logs, error) {
	limit, offset = LogLimit(limit), max(0, offset)
	page, err := s.store.ListLogs(ctx, tenant, activationID, offset, limit)
	if err != nil {
		return Logs{}, err
	}
	return Logs{
		Lines: page.Lines, First: offset, Next: page.Next, More: int64(len(page.Lines)) >= limit,
		Truncated: page.Truncated, EOF: page.End,
	}, nil
}
