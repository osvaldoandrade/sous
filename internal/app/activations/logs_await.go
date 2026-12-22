package activations

import (
	"context"
	"time"
)

// While a reader waits for lines of a log, the log is read again after
// LogPollMin, and then after waits that double up to LogPollMax, unless a
// Watcher tells sooner that the activation finished. The lines of a live log
// are written every half second at most (package livelog), so a reader that
// waits sees one within about a second of its writing.
const (
	LogPollMin = 100 * time.Millisecond
	LogPollMax = 500 * time.Millisecond
)

// WithLogPolling sets the first wait of AwaitLogs between two reads of a
// log, which doubles up to maxWait, instead of LogPollMin and LogPollMax.
func WithLogPolling(first, maxWait time.Duration) Option {
	return func(s *Service) { s.logPollMin, s.logPollMax = first, maxWait }
}

// AwaitLogs returns the page of the log of an activation that starts at
// offset, as Logs does, once it holds a line or ends the log, or when the
// wait WaitOf gives wait is over, whichever comes first; then the page is
// empty and does not end the log. Without a wait it is Logs. A reader that
// follows a log asks again from the Next of the page: while the function of
// a live log runs, the page holds the lines written since (domain.LogsLive),
// and once the activation finished, those of the whole log.
func (s *Service) AwaitLogs(ctx context.Context, tenant, activationID string, offset, limit int64, wait time.Duration) (Logs, error) {
	wait = WaitOf(wait)
	if wait == 0 {
		return s.Logs(ctx, tenant, activationID, offset, limit)
	}
	// The watch starts before the first read, so that an activation that
	// finishes in between is not missed.
	finished, stop := s.watcher.Watch(tenant, activationID)
	defer stop()
	over := time.NewTimer(wait)
	defer over.Stop()
	delay := s.logPollMin
	for {
		page, err := s.Logs(ctx, tenant, activationID, offset, limit)
		if err != nil || len(page.Lines) > 0 || page.EOF {
			return page, err
		}
		next := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			next.Stop()
			return page, ctx.Err()
		case <-over.C:
			next.Stop()
			return page, nil
		case <-finished:
			// A closed channel is ready forever: it told what it had to.
			finished = nil
		case <-next.C:
			delay = min(2*delay, s.logPollMax)
		}
		next.Stop()
	}
}
