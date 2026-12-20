package invocation

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Invoker runs an invocation whose caller waits for its outcome.
type Invoker interface {
	Invoke(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error)
}

// Queue takes the invocations that nobody waits for, for an invoker to run
// later.
type Queue interface {
	PublishInvocation(ctx context.Context, req domain.InvocationRequest) error
}

// Calls is how the callers of a function ask for an invocation: they resolve
// what they name, and the invocation of a caller that waits runs now, while
// that of one that does not wait is queued.
type Calls struct {
	resolver *Resolver
	invoker  Invoker
	queue    Queue
	newID    func() string
}

// NewCalls returns the calls over store, run by invoker or queued on queue.
// newID returns a new unique identifier.
func NewCalls(store Store, invoker Invoker, queue Queue, newID func() string) *Calls {
	return &Calls{resolver: NewResolver(store, nil), invoker: invoker, queue: queue, newID: newID}
}

// RefOf reads the reference a caller gives in a path: a positive number is a
// version, anything else an alias.
func RefOf(function, ref string) domain.Ref {
	if version, err := strconv.ParseInt(ref, 10, 64); err == nil && version > 0 {
		return domain.Ref{Function: function, Version: version}
	}
	return domain.Ref{Function: function, Alias: ref}
}

// ModeOf reads the mode a caller asks for: async, in any case, or sync.
func ModeOf(raw string) string {
	if strings.EqualFold(raw, domain.InvokeModeAsync) {
		return domain.InvokeModeAsync
	}
	return domain.InvokeModeSync
}

// Resolve finds the version that ref names, and its configuration, which
// says who may invoke it and for how long it runs. It does not check that
// the function is live: the invoker does, or Enqueue.
func (c *Calls) Resolve(ctx context.Context, tenant, namespace string, ref domain.Ref) (Target, error) {
	return c.resolver.Version(ctx, tenant, namespace, ref)
}

// Call is an invocation that a caller asks for.
type Call struct {
	// Target is what Resolve found.
	Target Target
	// ActivationID names the activation; without one it gets a new one.
	ActivationID string
	Principal    domain.Principal
	Trigger      domain.Trigger
	Event        any
	// Deadline is when the function must end.
	Deadline time.Time
}

// Request returns the invocation of a call, with a new request ID.
func (c *Calls) Request(call Call) domain.InvocationRequest {
	activationID := call.ActivationID
	if activationID == "" {
		activationID = c.newID()
	}
	return domain.InvocationRequest{
		ActivationID: activationID,
		RequestID:    "req_" + strings.ReplaceAll(c.newID(), "-", ""),
		Tenant:       call.Target.Tenant,
		Namespace:    call.Target.Namespace,
		Ref:          call.Target.Ref(),
		Trigger:      call.Trigger,
		Principal:    call.Principal,
		DeadlineMS:   call.Deadline.UnixMilli(),
		Event:        call.Event,
	}
}

// Run runs the invocation of a caller that waits, of the target it resolved.
// An invoker in this process takes the target along instead of reading the
// version again.
func (c *Calls) Run(ctx context.Context, target Target, req domain.InvocationRequest) (domain.InvocationResult, error) {
	return c.invoker.Invoke(WithTarget(ctx, target), req)
}

// Enqueue queues the invocation of a caller that does not wait. A deleted
// function is refused here, where the caller still hears of it: the refusal
// of the invoker that takes it from the queue would reach nobody.
func (c *Calls) Enqueue(ctx context.Context, req domain.InvocationRequest) error {
	if err := c.resolver.Live(ctx, req.Tenant, req.Namespace, req.Ref.Function); err != nil {
		return err
	}
	return c.queue.PublishInvocation(ctx, req)
}
