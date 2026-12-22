package invocation

import (
	"context"
	"sync"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Run runs an invocation and reports whether the function ran now.
type Run func() (result domain.InvocationResult, ran bool, err error)

// Flights runs one invocation of an activation at a time in this process.
// The same invocation arriving again while it runs, as two requests with one
// Idempotency-Key do, waits for the first and shares its outcome. The record
// of a finished activation serves those that come later, and the
// invocations of other processes. The zero value is ready to use.
type Flights struct {
	mu      sync.Mutex
	running map[string]*flight
}

// flight is an activation in progress and, once done is closed, its outcome.
type flight struct {
	done   chan struct{}
	result domain.InvocationResult
	err    error
}

// Do runs run for the activation, unless it runs already: then it waits for
// that run and returns its outcome, with ran false. An invocation without an
// activation ID shares nothing.
func (f *Flights) Do(ctx context.Context, tenant, activationID string, run Run) (domain.InvocationResult, bool, error) {
	if activationID == "" {
		return run()
	}
	key := tenant + "\x00" + activationID
	f.mu.Lock()
	if other, ok := f.running[key]; ok {
		f.mu.Unlock()
		select {
		case <-other.done:
			return other.result, false, other.err
		case <-ctx.Done():
			return domain.InvocationResult{}, false, ctx.Err()
		}
	}
	own := &flight{done: make(chan struct{})}
	if f.running == nil {
		f.running = make(map[string]*flight)
	}
	f.running[key] = own
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		delete(f.running, key)
		f.mu.Unlock()
		close(own.done)
	}()
	result, ran, err := run()
	own.result, own.err = result, err
	return result, ran, err
}

// Running returns how many activations run.
func (f *Flights) Running() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.running)
}
