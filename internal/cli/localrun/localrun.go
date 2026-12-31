// Package localrun runs a function on this machine, as cs fn test does: on
// the runtime its manifest names, with the limits and the capability checks
// of the platform. Offline it has none of the services of the platform: a
// call to cs.kv, cs.codeq, cs.http or the workflow API of Cadence fails with
// an error that says so. On a stack, a Wiring of the services of an
// installation makes them work, for the tenant the run names. Either way it
// runs one function: cs.invoke fails.
package localrun

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/fundir"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// The triggers a local run can pretend to come from.
const (
	TriggerAPI          = "api"
	TriggerHTTP         = "http"
	TriggerSchedule     = "schedule"
	TriggerSubscription = "subscription"
	TriggerCadence      = "cadence"
	// TriggerInvoke is a call of cs.invoke by another function.
	TriggerInvoke = domain.TriggerInvoke
)

// Triggers lists the triggers, the default first.
func Triggers() []string {
	return []string{TriggerAPI, TriggerHTTP, TriggerSchedule, TriggerSubscription, TriggerCadence, TriggerInvoke}
}

// DefaultTimeout is the deadline of a function whose manifest sets none.
const DefaultTimeout = 3 * time.Second

// Local is the tenant and the namespace of a run that names none, and the
// name of the function of every run.
const Local = "local"

// Input is what a local run gives the function.
type Input struct {
	// Event is what the function receives, any JSON value; {} when nil.
	Event any
	// Trigger is one of Triggers; TriggerAPI when empty.
	Trigger string
	// Env are the variables of the function (cs.env).
	Env map[string]string
	// Tenant is whom the function runs as: the tenant whose keys and topics
	// its calls reach on a stack. Namespace is the namespace it runs in.
	// Each is Local when empty.
	Tenant, Namespace string
	// Egress is what the hosts of the function's requests are checked
	// against besides its manifest: the egress policy of its tenant. Nil
	// checks none.
	Egress *egress.Matcher
}

// Result is the outcome of a local run: what cs invoke prints for an
// invocation of the platform, and the log of the run.
type Result struct {
	Invocation api.InvokeResult
	Logs       []string
	// Truncated says that the result, the error or the log was cut to its
	// size limit.
	Truncated bool
}

// Runner runs functions on this machine.
type Runner struct {
	runner *runtime.Runner
	now    func() time.Time
}

// New returns a runner of the runtimes assemble builds for w, besides cs-js.
func New(assemble runtime.Assembler, w runtime.Wiring, now func() time.Time) *Runner {
	return &Runner{runner: runtime.New(w, assemble.Build(w)), now: now}
}

// Offline returns a runner whose functions cannot reach the services of the
// platform: their calls to cs.kv, cs.codeq, cs.http and the workflow API of
// Cadence fail, each with an error that says why.
func Offline(assemble runtime.Assembler, now func() time.Time) *Runner {
	return New(assemble, OfflineWiring(), now)
}

// OnStack returns a runner whose functions reach the services of a Sous
// installation through w: their keys, their messages and their calls to
// Cadence go where w says, as the tenant of each run, and their requests
// leave this machine. The runner still runs one function: a call of
// cs.invoke fails with ErrNoInvoke, whatever w wires.
func OnStack(assemble runtime.Assembler, w runtime.Wiring, now func() time.Time) *Runner {
	w.Invoker = noInvoker{}
	return New(assemble, w, now)
}

// ErrOffline is the cause of a call of a function to a service of the
// platform in an offline run.
var ErrOffline = errors.New("cs fn test runs the function without the services of the platform; give it those of a stack with --stack, or run it on a stack with cs fn deploy and cs invoke")

// ErrNoInvoke is the cause of a call of cs.invoke in a local run, offline
// or on a stack: nothing here runs the function it names.
var ErrNoInvoke = errors.New("cs fn test runs one function, on this machine, and none that it calls; run it on the platform with cs fn deploy and cs invoke")

// OfflineWiring is the wiring of an offline run.
func OfflineWiring() runtime.Wiring {
	return runtime.Wiring{
		KV:         offlineKV{},
		CodeQ:      offlineCodeQ{},
		Workflows:  offlineWorkflows{},
		Invoker:    noInvoker{},
		HTTPClient: &http.Client{Transport: offlineTransport{}},
		// Nothing is dialed offline: the check of the addresses a request
		// would reach is left out, so that a request fails as offline rather
		// than on the name of its host. The manifest's allowHosts still
		// apply.
		AllowPrivateHosts: true,
	}
}

type offlineKV struct{}

func (offlineKV) Get(context.Context, string, string) (string, error) {
	return "", offline("cs.kv.get")
}

func (offlineKV) Set(context.Context, string, string, string, int) error {
	return offline("cs.kv.set")
}

func (offlineKV) Del(context.Context, string, string) error { return offline("cs.kv.del") }

func (offlineKV) Incr(context.Context, string, string, int64, int) (int64, error) {
	return 0, offline("cs.kv.incr")
}

func (offlineKV) SetIf(context.Context, string, string, string, domain.KVCondition, int) (bool, error) {
	return false, offline("cs.kv.setIf")
}

type offlineCodeQ struct{}

func (offlineCodeQ) Publish(context.Context, string, string, any) error {
	return offline("cs.codeq.publish")
}

// noInvoker refuses the calls of cs.invoke.
type noInvoker struct{}

func (noInvoker) InvokeFunction(context.Context, domain.InvocationRequest, domain.FunctionCall) (domain.InvocationResult, error) {
	return domain.InvocationResult{}, fmt.Errorf("cs.invoke is not available: %w", ErrNoInvoke)
}

type offlineTransport struct{}

func (offlineTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, offline("cs.http.fetch")
}

func offline(call string) error {
	return &offlineError{call: call}
}

type offlineError struct{ call string }

func (e *offlineError) Error() string { return e.call + " is not available: " + ErrOffline.Error() }

func (e *offlineError) Unwrap() error { return ErrOffline }

// Run runs f with in.
func (r *Runner) Run(ctx context.Context, f fundir.Function, in Input) (Result, error) {
	files, err := freezeImports(ctx, f)
	if err != nil {
		return Result{}, err
	}
	bundleBytes, _, _, err := bundle.BuildCanonical(files)
	if err != nil {
		return Result{}, failure.Wrap(err, "could not build the bundle of "+f.Dir, "")
	}
	timeout := DefaultTimeout
	if f.Manifest.Limits.TimeoutMS > 0 {
		timeout = time.Duration(f.Manifest.Limits.TimeoutMS) * time.Millisecond
	}
	tenant, namespace := cmp.Or(in.Tenant, Local), cmp.Or(in.Namespace, Local)
	trigger, err := triggerOf(in.Trigger, tenant, namespace)
	if err != nil {
		return Result{}, err
	}
	if len(in.Env) > 0 {
		ctx = runtime.WithEnv(ctx, in.Env)
	}
	// As the invoker holds the requests of a function to the egress policy
	// of its tenant.
	ctx = runtime.WithEgressMatcher(ctx, in.Egress)
	if in.Event == nil {
		in.Event = map[string]any{}
	}
	id := uuid.NewString()
	out := r.runner.Execute(ctx, bundleBytes, domain.InvocationRequest{
		ActivationID: id,
		RequestID:    "req_" + uuid.NewString(),
		Tenant:       tenant,
		Namespace:    namespace,
		Ref:          domain.Ref{Function: Local, Alias: Local, Version: 1},
		Trigger:      trigger,
		Principal:    domain.Principal{Sub: "cli", Roles: []string{"role:app"}},
		DeadlineMS:   r.now().Add(timeout).UnixMilli(),
		Event:        in.Event,
	})
	return Result{Invocation: invokeResult(id, out), Logs: out.Logs, Truncated: out.Truncated}, nil
}

// freezeImports returns the files of f with the imports its manifest names by
// path resolved, as a publish resolves them. An import by url is downloaded
// by the control plane, from the mirrors its operator allows: a run on this
// machine downloads nothing, and fails.
func freezeImports(ctx context.Context, f fundir.Function) (map[string][]byte, error) {
	for _, name := range slices.Sorted(maps.Keys(f.Manifest.Imports)) {
		if f.Manifest.Imports[name].URL != "" {
			return nil, failure.Usage(fmt.Sprintf("cs fn test cannot run a function that imports %q by url: only a publish downloads it", name),
				"keep the module in the directory of the function and import it by path, or test the function with cs fn deploy and cs invoke")
		}
	}
	resolved, err := bundle.NewResolver(bundle.ResolverOptions{}).Resolve(ctx, f.Manifest, f.Files)
	if err != nil {
		return nil, failure.Wrap(err, "could not resolve the imports of "+f.Dir, "fix imports in the manifest")
	}
	return resolved.Files, nil
}

// CheckTrigger fails, as wrong usage, unless name is one of Triggers or
// empty: with what Run fails for such a name, for whoever wants to say so
// before it prepares a run.
func CheckTrigger(name string) error {
	_, err := triggerOf(name, Local, Local)
	return err
}

// triggerOf is the trigger of a local run of a function of tenant, in
// namespace, with the keys of its source that the platform sets.
func triggerOf(name, tenant, namespace string) (domain.Trigger, error) {
	var source map[string]any
	switch name {
	case TriggerAPI, "":
		name, source = TriggerAPI, map[string]any{"path": "/v1/tenants/" + tenant + "/namespaces/" + namespace + "/functions/" + Local + ":invoke", "mode": "sync"}
	case TriggerHTTP:
		source = map[string]any{"path": "/v1/web/" + tenant + "/" + namespace + "/" + Local + "/" + Local, "traceparent": ""}
	case TriggerSchedule:
		source = map[string]any{"schedule_name": "local", "tick_id": uuid.NewString(), "attempt": 1}
	case TriggerSubscription:
		source = map[string]any{"binding": "local", "topic": "local", "envelope_id": uuid.NewString(), "delivery": 1, "attempt": 1}
	case TriggerCadence:
		source = map[string]any{
			"domain": "local", "tasklist": "local", "workflowId": "local", "runId": uuid.NewString(),
			"activityId": "1", "activityType": "local", "workflowType": "local", "attempt": 0,
		}
	case TriggerInvoke:
		caller := uuid.NewString()
		source = map[string]any{"parent_activation_id": caller, "root_activation_id": caller, "depth": 1}
	default:
		return domain.Trigger{}, failure.Usagef("unknown trigger %q: use one of %s", name, strings.Join(Triggers(), ", "))
	}
	return domain.Trigger{Type: name, Source: source}, nil
}

// invokeResult is the outcome out as the answer of a synchronous :invoke.
func invokeResult(id string, out runtime.ExecutionOutput) api.InvokeResult {
	res := api.InvokeResult{ActivationID: id, DurationMS: out.DurationMS, Status: out.Status}
	if e := out.Error; e != nil {
		res.Error = &api.InvocationError{Type: e.Type, Message: e.Message, Stack: e.Stack, Code: e.Code, Retryable: e.Retryable}
	}
	if r := out.Result; r != nil {
		res.Result = &api.FunctionResponse{StatusCode: r.StatusCode, Headers: r.Headers, Body: r.Body, IsBase64Encoded: r.IsBase64Encoded}
	}
	return res
}
