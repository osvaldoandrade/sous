package invoker

import (
	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

var _ runtime.FunctionInvoker = (*invocation.Nested)(nil)

// functionCalls runs the calls that functions make to other functions of
// their tenant (cs.invoke) through this executor, as invocations whose
// caller waits, at most cs_invoker_pool.limits.invoke_depth calls deep. The
// runtimes of the invoker reach it directly, and the processes of functions
// through the worker pool.
func (e *Executor) functionCalls() *invocation.Nested {
	calls := invocation.NewCalls(e.store, e, nil, uuid.NewString, invocation.WithClock(e.clock), invocation.WithActivationTTL(e.activationTTL()))
	return invocation.NewNested(calls, e.store, e.cfg.CSInvokerPool.InvokeDepth(), e.clock)
}
