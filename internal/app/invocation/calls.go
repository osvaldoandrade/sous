package invocation

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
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

// ActivationStarter records an activation that is not over. A queued record
// is written only where the activation has none: it returns false otherwise.
type ActivationStarter interface {
	StartActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error)
}

// CallStore is the storage of Calls: what the Resolver reads, and the records
// of the activations that are queued.
type CallStore interface {
	Store
	ActivationStarter
	ActivationReader
}

// Calls is how the callers of a function ask for an invocation: they resolve
// what they name, and the invocation of a caller that waits runs now, while
// that of one that does not wait is queued.
type Calls struct {
	resolver    *Resolver
	reading     Reading
	activations ActivationStarter
	records     ActivationReader
	invoker     Invoker
	queue       Queue
	newID       func() string
	now         func() time.Time
	ttl         time.Duration
}

// CallOption changes how Calls work.
type CallOption func(*Calls)

// WithClock makes Calls read the time from now instead of the system clock.
func WithClock(now func() time.Time) CallOption { return func(c *Calls) { c.now = now } }

// WithActivationTTL sets how long the record of a queued activation lives
// before it runs. Without it the record does not expire.
func WithActivationTTL(ttl time.Duration) CallOption { return func(c *Calls) { c.ttl = ttl } }

// WithReading makes Calls resolve what callers name as reading says: what
// they keep of what they read, and how long a read may take. Without it they
// read everything each time, in the time of the caller.
func WithReading(reading Reading) CallOption { return func(c *Calls) { c.reading = reading } }

// NewCalls returns the calls over store, run by invoker or queued on queue.
// newID returns a new unique identifier.
func NewCalls(store CallStore, invoker Invoker, queue Queue, newID func() string, opts ...CallOption) *Calls {
	c := &Calls{activations: store, records: store, invoker: invoker, queue: queue, newID: newID, now: time.Now}
	for _, opt := range opts {
		opt(c)
	}
	c.resolver = NewReadingResolver(store, nil, c.reading)
	return c
}

// RefOf reads the reference a caller gives in a path: a positive number is a
// version, anything else an alias.
func RefOf(function, ref string) domain.Ref {
	if version, err := strconv.ParseInt(ref, 10, 64); err == nil && version > 0 {
		return domain.Ref{Function: function, Version: version}
	}
	return domain.Ref{Function: function, Alias: ref}
}

// ParseMode reads the mode a caller asks for: sync, also when it names none,
// or async, in any case. Any other mode is CS_VALIDATION_FAILED.
func ParseMode(raw string) (string, error) {
	switch {
	case raw == "" || strings.EqualFold(raw, domain.InvokeModeSync):
		return domain.InvokeModeSync, nil
	case strings.EqualFold(raw, domain.InvokeModeAsync):
		return domain.InvokeModeAsync, nil
	}
	return "", cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf("mode must be %s or %s, not %q", domain.InvokeModeSync, domain.InvokeModeAsync, raw))
}

// Resolve finds the version that ref names, and its configuration, which
// says who may invoke it and for how long it runs. The invoker checks that
// the function is live, or Enqueue; Calls that keep versions check it here
// as well (Resolver.Version).
func (c *Calls) Resolve(ctx context.Context, tenant, namespace string, ref domain.Ref) (Target, error) {
	return c.resolver.Version(ctx, tenant, namespace, ref)
}

// Call is an invocation that a caller asks for.
type Call struct {
	// Target is what Resolve found.
	Target Target
	// ActivationID names the activation; without one it gets a new one. A
	// call that names its activation, as one with an Idempotency-Key does,
	// may come again under that name, and its invocation is Keyed.
	ActivationID string
	Principal    domain.Principal
	Trigger      domain.Trigger
	Event        any
	// Deadline is when the function must end.
	Deadline time.Time
}

// Request returns the invocation of a call, with a new request ID. The
// activation of a call that waits and names none is new: the invoker does
// not look for it on record.
func (c *Calls) Request(call Call) domain.InvocationRequest {
	activationID := call.ActivationID
	if activationID == "" {
		activationID = c.newID()
	}
	req := domain.InvocationRequest{
		ActivationID: activationID,
		RequestID:    "req_" + strings.ReplaceAll(c.newID(), "-", ""),
		Tenant:       call.Target.Tenant,
		Namespace:    call.Target.Namespace,
		Ref:          call.Target.Ref(),
		Trigger:      call.Trigger,
		Principal:    call.Principal,
		DeadlineMS:   call.Deadline.UnixMilli(),
		Event:        call.Event,
		Keyed:        call.ActivationID != "",
	}
	req.NewActivation = call.ActivationID == "" && req.CallerWaits()
	return req
}

// Run runs the invocation of a caller that waits, of the target it resolved.
// An invoker in this process takes the target along instead of reading the
// version again.
func (c *Calls) Run(ctx context.Context, target Target, req domain.InvocationRequest) (domain.InvocationResult, error) {
	return c.invoker.Invoke(WithTarget(ctx, target), req)
}

// Enqueue queues the invocation of a caller that does not wait.
//
// A deleted function is refused here, where the caller still hears of it: the
// refusal of the invoker that takes it from the queue would reach nobody. The
// activation is recorded as queued before the invocation is queued, so that
// the caller can read it as soon as it is answered, and so that a record that
// cannot be written leaves nothing on the queue. Should the queue refuse the
// invocation, the queued record stays, and expires unless the call is made
// again under the same activation, as a retry with its Idempotency-Key is: an
// activation that is still queued is queued again, since the invoker runs an
// activation once however many times it is delivered, while one that started
// or finished is not.
func (c *Calls) Enqueue(ctx context.Context, req domain.InvocationRequest) error {
	if err := c.resolver.Live(ctx, req.Tenant, req.Namespace, req.Ref.Function); err != nil {
		return err
	}
	queued, err := c.activations.StartActivation(ctx, Queued(req, c.now().UnixMilli()), c.ttl)
	if err != nil {
		return err
	}
	if !queued {
		recorded, err := c.records.GetActivation(ctx, req.Tenant, req.ActivationID)
		if err != nil {
			return err
		}
		if recorded.Status != domain.ActivationQueued {
			return nil
		}
	}
	return c.queue.PublishInvocation(ctx, req)
}
