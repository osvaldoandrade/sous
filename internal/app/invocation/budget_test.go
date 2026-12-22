package invocation

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// stalled is a read that answers only when its ctx ends, and counts its
// attempts.
func stalled(attempts *int) func(context.Context) error {
	return func(ctx context.Context) error {
		*attempts++
		<-ctx.Done()
		return ctx.Err()
	}
}

// A read that does not answer is given up after each attempt's time, and
// made again as often as the budget allows; then it fails as storage that
// is not there.
func TestAReadThatStallsEndsWithItsBudget(t *testing.T) {
	budget := ReadBudget{Attempt: 20 * time.Millisecond, Attempts: 2}
	attempts := 0
	started := time.Now()
	err := budget.Read(context.Background(), stalled(&attempts))
	took := time.Since(started)
	if codeOf(err) != cserrors.CSStorageUnavailable || !errors.Is(err, context.DeadlineExceeded) || attempts != 2 {
		t.Fatalf("a stalled read: %v after %d attempts", err, attempts)
	}
	if took < 40*time.Millisecond || took > time.Second {
		t.Fatalf("a stalled read took %v", took)
	}
}

// Only an attempt that ran out of its time is made again.
func TestOnlyAReadThatRanOutOfTimeIsMadeAgain(t *testing.T) {
	budget := ReadBudget{Attempt: 20 * time.Millisecond, Attempts: 3}
	attempts := 0
	err := budget.Read(context.Background(), func(ctx context.Context) error {
		attempts++
		if attempts == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	if err != nil || attempts != 2 {
		t.Fatalf("a read that answers the second time: %v after %d attempts", err, attempts)
	}
	down := cserrors.New(cserrors.CSStorageUnavailable, "down")
	attempts = 0
	if err := budget.Read(context.Background(), func(context.Context) error { attempts++; return down }); !errors.Is(err, down) || attempts != 1 {
		t.Fatalf("a read that fails: %v after %d attempts", err, attempts)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	attempts = 0
	if err := budget.Read(ctx, stalled(&attempts)); !errors.Is(err, context.DeadlineExceeded) || attempts != 1 {
		t.Fatalf("a read whose caller gave up: %v after %d attempts", err, attempts)
	}
}

// Without a budget a read has the time its caller gives it.
func TestAReadWithoutABudgetHasItsCallersTime(t *testing.T) {
	err := ReadBudget{}.Read(context.Background(), func(ctx context.Context) error {
		if _, ok := ctx.Deadline(); ok {
			return errors.New("a deadline")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The reads of a resolution keep to its budget: a storage that stalls fails
// the invocation within it, as storage that is not there.
func TestAResolutionReadsWithinItsBudget(t *testing.T) {
	store := newMemStore("code")
	store.stall = true
	resolver := NewReadingResolver(store, nil, Reading{Caches: keeping(), Budget: ReadBudget{Attempt: 20 * time.Millisecond, Attempts: 2}})
	started := time.Now()
	_, err := resolver.Resolve(context.Background(), invocationOf(domain.Ref{Function: "pay", Alias: "prod"}))
	if codeOf(err) != cserrors.CSStorageUnavailable || FailedStep(err) != StepFunction || store.reads["GetFunction"] != 2 || time.Since(started) > time.Second {
		t.Fatalf("Resolve with a stalled storage: %v at step %q after %d reads and %v", err, FailedStep(err), store.reads["GetFunction"], time.Since(started))
	}
}
