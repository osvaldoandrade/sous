// Package invoke is how the roles of Sous ask for a function to run.
//
// An invocation whose caller waits for the answer goes straight to an
// invoker: the one in the same process, or one in another process over HTTP
// (Remote). Nothing is queued on that path. Work that nobody waits for goes
// through codeQ instead and reaches an invoker from there.
package invoke

import (
	"context"
	"net/http"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Invoker runs one invocation to its outcome.
//
// The outcome of the function, including its failure, is the result. An
// error means that there is no outcome: the invocation was refused (the
// invoker is at a limit, which the caller sees as 429), or something the
// invoker depends on failed.
type Invoker interface {
	Invoke(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error)
}

// Func adapts a function to Invoker.
type Func func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error)

func (f Func) Invoke(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
	return f(ctx, req)
}

// ExtendWriteDeadline lets a server answer a request that waits for a
// function. The server's write timeout runs from the end of the request's
// headers, and a function may run for longer: up to 15 minutes. The answer
// to such a request gets the same write timeout counted from the function's
// deadline instead. A server without a write timeout (0) is left as it is.
func ExtendWriteDeadline(w http.ResponseWriter, deadline time.Time, writeTimeout time.Duration) error {
	if writeTimeout <= 0 {
		return nil
	}
	return http.NewResponseController(w).SetWriteDeadline(deadline.Add(writeTimeout))
}
