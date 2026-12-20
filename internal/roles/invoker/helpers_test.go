package invoker

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// invoker is the name the tests of this package know the Executor by.
type invoker = Executor

// handleInvocation runs one invocation as Invoke does and returns only
// whether it could run.
func (e *Executor) handleInvocation(ctx context.Context, _ messaging.Envelope, req domain.InvocationRequest) error {
	_, err := e.Invoke(ctx, req)
	return err
}

// executeOnce runs one invocation and returns its outcome.
func (e *Executor) executeOnce(ctx context.Context, _ messaging.Envelope, req domain.InvocationRequest) (domain.InvocationResult, error) {
	return e.Invoke(ctx, req)
}
