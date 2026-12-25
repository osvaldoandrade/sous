//go:build !unix

package worker

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// Supported reports whether this system can run functions in processes of
// their own.
const Supported = false

var errUnsupported = errors.New("worker: this system cannot run functions in processes of their own")

// Protect does nothing on this system.
func Protect() {}

// RunIfChild does nothing on this system.
func RunIfChild(runtime.Assembler) {}

// IsChild reports false on this system.
func IsChild() bool { return false }

// Config is what a Pool needs.
type Config struct {
	Command               []string
	Spare                 int
	SpareMin              int
	Keep                  int
	KeptIdle              time.Duration
	MaxUses               int
	KV                    runtime.KVProvider
	CodeQ                 runtime.CodeQProvider
	Cadence               runtime.CadenceProvider
	Workflows             runtime.CadenceWorkflows
	Invoker               runtime.FunctionInvoker
	MaxResultBytes        int
	MaxErrorBytes         int
	MaxLogBytes           int
	CodeCacheBytes        int64
	AllowPrivateHosts     bool
	IsolatePython         bool
	PythonScratchMB       int
	ParentActivationHosts []string
	Logger                *observability.Logger
	Started               func(how string)
	Stopped               func(reason string)
}

// Job is one invocation.
type Job struct {
	Function     string
	Bundle       []byte
	Request      domain.InvocationRequest
	Env          map[string]string
	Egress       *egress.Policy
	Capabilities domain.ManifestCapabilities
	MemoryMB     int
	Deadline     time.Time
	Trace        map[string]string
	Log          func(line string)
}

// Pool cannot be had on this system.
type Pool struct{}

// New fails on this system.
func New(Config) (*Pool, error) { return nil, errUnsupported }

// Close does nothing.
func (*Pool) Close() {}

// Execute fails on this system.
func (*Pool) Execute(context.Context, Job) (runtime.ExecutionOutput, error) {
	return runtime.ExecutionOutput{}, errUnsupported
}
