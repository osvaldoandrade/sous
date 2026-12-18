// Package invoke is how the roles of Sous ask for a function to run.
//
// An invocation whose caller waits for the answer goes straight to an
// invoker: the one in the same process, or one in another process over HTTP
// (Remote). Nothing is queued on that path. Work that nobody waits for goes
// through codeQ instead and reaches an invoker from there.
package invoke

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/api"
)

// Invoker runs one invocation to its outcome.
//
// The outcome of the function, including its failure, is the result. An
// error means that there is no outcome: the invocation was refused (the
// invoker is at a limit, which the caller sees as 429), or something the
// invoker depends on failed.
type Invoker interface {
	Invoke(ctx context.Context, req api.InvocationRequest) (api.InvocationResult, error)
}

// Func adapts a function to Invoker.
type Func func(ctx context.Context, req api.InvocationRequest) (api.InvocationResult, error)

func (f Func) Invoke(ctx context.Context, req api.InvocationRequest) (api.InvocationResult, error) {
	return f(ctx, req)
}
