package invoker

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// invoker is the name the tests of this package know the Executor by.
type invoker = Executor

// handleInvocation runs one invocation as Invoke does and returns only
// whether it could run.
func (e *Executor) handleInvocation(ctx context.Context, _ messaging.Envelope, req api.InvocationRequest) error {
	_, err := e.Invoke(ctx, req)
	return err
}

// executeOnce runs one invocation and returns its outcome.
func (e *Executor) executeOnce(ctx context.Context, _ messaging.Envelope, req api.InvocationRequest) (api.InvocationResult, error) {
	return e.Invoke(ctx, req)
}
