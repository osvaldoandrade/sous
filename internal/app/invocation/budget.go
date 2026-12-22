package invocation

import (
	"context"
	"errors"
	"fmt"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// ReadBudget bounds a read of the storage on the way to running a function:
// an attempt that takes longer than Attempt is given up and made again, up
// to Attempts attempts in all. The zero value gives a read the time of its
// caller.
type ReadBudget struct {
	Attempt  time.Duration
	Attempts int
}

// Read runs read within the budget. Only an attempt that ran out of its own
// time is made again: one that failed otherwise, or whose caller gave up,
// is not. A read that ran out of every attempt fails with
// CS_STORAGE_UNAVAILABLE.
func (b ReadBudget) Read(ctx context.Context, read func(context.Context) error) error {
	if b.Attempt <= 0 {
		return read(ctx)
	}
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, b.Attempt)
		err := read(attemptCtx)
		late := errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
		cancel()
		switch {
		case err == nil || !late || ctx.Err() != nil:
			return err
		case attempt >= b.Attempts:
			return cserrors.Wrap(cserrors.CSStorageUnavailable,
				fmt.Sprintf("the storage did not answer in %d attempts of %v", attempt, b.Attempt), err)
		}
	}
}

// readWithin reads a value within budget.
func readWithin[V any](ctx context.Context, budget ReadBudget, read func(context.Context) (V, error)) (V, error) {
	var v V
	err := budget.Read(ctx, func(ctx context.Context) (err error) {
		v, err = read(ctx)
		return err
	})
	return v, err
}
