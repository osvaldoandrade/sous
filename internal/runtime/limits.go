package runtime

import (
	"context"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// The error types of an invocation that was stopped at one of its limits,
// or whose process ended without an answer. Timeout and Canceled are older
// and are set where they happen.
const (
	// ErrorTypeMemoryLimit: the function used more memory than its
	// memoryMb.
	ErrorTypeMemoryLimit = "MemoryLimitExceeded"
	// ErrorTypeCPULimit: the function used more processor time than its
	// timeout allows.
	ErrorTypeCPULimit = "CPULimitExceeded"
	// ErrorTypeStackOverflow: the function nested more calls than
	// MaxCallStackSize.
	ErrorTypeStackOverflow = "StackOverflow"
	// ErrorTypeCrashed: the process that ran the function ended without an
	// answer, for a reason that is none of the above.
	ErrorTypeCrashed = "RuntimeCrashed"
)

// MaxCallStackSize is how many calls a cs-js function may nest. Without a
// limit, a function that recurses forever grows the stack until the process
// that runs it dies.
const MaxCallStackSize = 10000

// CPUTimeSlack is how far below its limit of processor time a process may be
// reported to have ended, and still have ended at the limit: the system
// counts in ticks.
const CPUTimeSlack = 100 * time.Millisecond

// Limits are the limits of one invocation that do not come from its bundle.
type Limits struct {
	// MemoryMB is the memory the function may use. Zero means what the
	// manifest of its bundle says.
	MemoryMB int
}

type limitsKey struct{}

// WithLimits gives the runtimes the limits of the version being invoked,
// which may differ from the ones in the manifest of its bundle.
func WithLimits(ctx context.Context, l Limits) context.Context {
	return context.WithValue(ctx, limitsKey{}, l)
}

// MemoryLimitMB is the memory limit of the invocation: the one set with
// WithLimits, or else the manifest's.
func MemoryLimitMB(ctx context.Context, manifest domain.Manifest) int {
	if l, ok := ctx.Value(limitsKey{}).(Limits); ok && l.MemoryMB > 0 {
		return l.MemoryMB
	}
	return manifest.Limits.MemoryMB
}

// MemoryLimitMessage is what a function that passed its memory limit is
// told, in every runtime.
func MemoryLimitMessage(memoryMB int) string {
	if memoryMB <= 0 {
		return "the function used more memory than its limit"
	}
	return fmt.Sprintf("the function used more memory than its limit of %d MB", memoryMB)
}

// MemoryGuard ends the process that runs a function when the function makes
// it hold more memory than it may. Only a process that runs one function has
// one: inside the invoker there is nothing to measure a single function by.
type MemoryGuard interface {
	// Arm starts the guard. From here on the process may grow by
	// limitBytes; what it holds already is the runtime's own.
	Arm(limitBytes int64)
}

type memoryGuardKey struct{}

// WithMemoryGuard gives the runtimes the guard of the process they run in.
func WithMemoryGuard(ctx context.Context, g MemoryGuard) context.Context {
	if g == nil {
		return ctx
	}
	return context.WithValue(ctx, memoryGuardKey{}, g)
}

// ArmMemoryGuard starts the guard of the process, if it has one. A runtime
// calls it once it knows the limit, just before the code of the function
// runs.
func ArmMemoryGuard(ctx context.Context, limitBytes int64) {
	if g, ok := ctx.Value(memoryGuardKey{}).(MemoryGuard); ok && limitBytes > 0 {
		g.Arm(limitBytes)
	}
}

type logSinkKey struct{}

// WithLogSink has the runtimes hand over each log line as the function
// writes it, besides returning them all at the end. A process that may be
// ended at any moment uses it, so that what the function logged until then
// is not lost with the process, and so does the invoker for a function whose
// log is written while it runs. A nil sink takes away the one ctx carries: a
// function that another runs in the same process does not hand its lines to
// its caller's. On a context without one it returns ctx itself.
func WithLogSink(ctx context.Context, sink func(line string)) context.Context {
	if sink == nil && LogSink(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, logSinkKey{}, sink)
}

// LogSink returns the sink set with WithLogSink, or nil.
func LogSink(ctx context.Context) func(line string) {
	sink, _ := ctx.Value(logSinkKey{}).(func(line string))
	return sink
}
