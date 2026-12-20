package activations

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// MaxWait is the longest a reader waits for an activation to finish. A longer
// wait is cut to it.
const MaxWait = 60 * time.Second

// While a reader waits, the record is read again after PollMin, and then
// after waits that double up to PollMax, unless a Watcher tells sooner that
// the activation finished: an invoker of another process tells nobody here.
const (
	PollMin = 100 * time.Millisecond
	PollMax = 2 * time.Second
)

// WaitOf returns how long Await waits when a reader asks for asked: at most
// MaxWait, and nothing for a wait below nothing.
func WaitOf(asked time.Duration) time.Duration { return min(max(asked, 0), MaxWait) }

// Await returns the record of an activation once it reached its final state,
// or when the wait WaitOf gives wait is over, whichever comes first: the
// status of the record says which. Without a wait it is Get. An activation
// that is not on record, or that expired, is reported at once, as Get
// reports it.
func (s *Service) Await(ctx context.Context, tenant, activationID string, wait time.Duration) (domain.Activation, error) {
	wait = WaitOf(wait)
	if wait == 0 {
		return s.Get(ctx, tenant, activationID)
	}
	// The watch starts before the first read, so that an activation that
	// finishes in between is not missed.
	finished, stop := s.watcher.Watch(tenant, activationID)
	defer stop()
	rec, err := s.store.GetActivation(ctx, tenant, activationID)
	if err != nil || rec.Finished() {
		return rec, err
	}
	return s.poll(ctx, tenant, activationID, rec, finished, wait)
}

// poll reads the record of a running or queued activation again until it
// finished or wait is over, and returns the last record it read.
func (s *Service) poll(ctx context.Context, tenant, activationID string, rec domain.Activation, finished <-chan struct{}, wait time.Duration) (domain.Activation, error) {
	over := time.NewTimer(wait)
	defer over.Stop()
	delay := s.pollMin
	for {
		next := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			next.Stop()
			return rec, ctx.Err()
		case <-over.C:
			next.Stop()
			return rec, nil
		case <-finished:
			// A closed channel is ready forever: it told what it had to.
			finished = nil
		case <-next.C:
			delay = min(2*delay, s.pollMax)
		}
		next.Stop()
		var err error
		if rec, err = s.store.GetActivation(ctx, tenant, activationID); err != nil || rec.Finished() {
			return rec, err
		}
	}
}
