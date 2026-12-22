// Package invoker is the role that runs functions. Its Executor admits an
// invocation, runs it and records what happened, for two kinds of caller:
// the roles that have somebody waiting for the answer, which call Invoke
// directly or through the internal HTTP endpoint, and the consumers of this
// role, which take from codeQ the work that nobody waits for.
//
// The rules of an invocation are in internal/app/invocation. The Executor
// is the adapter that gives them the storage, the queue, the runtimes, the
// pool of processes, the secrets and the egress policy.
package invoker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/activations"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/app/invocation/livelog"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/worker"
)

// recordTimeout bounds the writes that clean up after a run whose caller
// may be gone.
const recordTimeout = 10 * time.Second

// Executor runs functions.
type Executor struct {
	cfg    config.Config
	store  persistence.Provider
	broker messaging.Provider
	runner *runtime.Runner
	// workers runs each invocation in a process of its own. It is nil when
	// functions run inside the invoker (cs_invoker_pool.isolation.mode).
	workers  *worker.Pool
	logger   *observability.Logger
	gate     *invocation.Gate
	samplers *samplerCache
	clock    func() time.Time
	bundles  *bundleCache
	// reading is how the executor reads what an invocation names: the
	// caches of the process and the budget of each read.
	reading invocation.Reading
	// egressPolicies keeps the egress policies of the tenants; nil keeps
	// none.
	egressPolicies invocation.Cache[string, *egress.Policy]
	// secretsProvider resolves VersionConfig.Secrets references at
	// activation start so the runtime can expose them via cs.env.get.
	secretsProvider secrets.Provider
	// installation recognizes the other processes of this installation on
	// the internal endpoint. It is nil in an Executor that serves none.
	installation *invoke.Installation
	// recorder makes the activations durable (roles.Deps.Recorder); nil
	// writes each one to the store before the invocation is answered.
	recorder invocation.Recorder
	// liveLogs are the settings of the writers of the logs that are live
	// (domain.LogsLive): the log limit and the metrics, and else the
	// defaults of package livelog.
	liveLogs livelog.Options

	// flights holds the activations this process is running, so that the
	// same invocation arriving twice at once runs once.
	flights invocation.Flights
	// watchers are told of each activation whose final state this executor
	// recorded. Nil tells nobody.
	watchers *activations.Hub

	retryMetrics *retryMetrics
	metrics      *observability.Metrics
	// code counts the lookups of compiled code the runtimes report.
	code codeLookups
	// stages measure where the time of each invocation goes. Nil measures
	// nothing.
	stages *observability.Stages
	// tracing carries the trace context of an invocation into the process
	// of its function. Nil carries none.
	tracing *observability.Tracing
	// defaultRetryPolicy applies to the invocations that nobody waits for.
	// It comes from cs_invoker_pool.retry.
	defaultRetryPolicy domain.RetryPolicy
}

var _ invoke.Invoker = (*Executor)(nil)

// New builds the executor of this process from the shared dependencies.
func New(deps roles.Deps) (*Executor, error) {
	cfg := deps.Config
	installation := deps.Installation
	if installation == nil {
		return nil, errors.New("the invoker role needs the identity of the installation (roles.Deps.Installation)")
	}
	e := &Executor{
		cfg:                cfg,
		store:              deps.Store,
		broker:             deps.Broker,
		secretsProvider:    deps.Secrets,
		installation:       installation,
		logger:             observability.NewLogger("cs-invoker"),
		gate:               invocation.NewGate(cfg.CSInvokerPool.Workers.MaxInflight, newTenantInflight(tenantInflightCapacity())),
		samplers:           newSamplerCache(),
		clock:              time.Now,
		bundles:            newBundleCache(cfg.CSInvokerPool.Cache.BundlesMax, cfg.CSInvokerPool.Cache.BytesMax),
		reading:            deps.Reading,
		egressPolicies:     deps.EgressPolicies,
		retryMetrics:       &retryMetrics{},
		metrics:            deps.Metrics,
		stages:             observability.NewStages(deps.Metrics, deps.Tracing),
		tracing:            deps.Tracing,
		defaultRetryPolicy: defaultRetryPolicyFromConfig(cfg),
		watchers:           &activations.Hub{},
		recorder:           deps.Recorder,
		liveLogs:           livelog.Options{MaxBytes: cfg.CSInvokerPool.Limits.MaxLogBytes, Metrics: deps.Metrics},
	}
	e.exposeCounts()
	functionKV := runtimeKV{store: deps.Store}
	functionPublisher := newRuntimePublisher(deps.Broker, cfg)
	caps := cfg.CSInvokerPool.Limits
	isolatePython, warning := pythonIsolation(cfg.CSInvokerPool)
	if warning != "" {
		e.logger.Warn(context.Background(), warning)
	}
	wiring := runtime.Wiring{
		KV: functionKV, CodeQ: functionPublisher, Cadence: deps.CadenceHeartbeats, Invoker: e.functionCalls(),
		MaxResultBytes: caps.MaxResultBytes, MaxErrorBytes: caps.MaxErrorBytes, MaxLogBytes: caps.MaxLogBytes,
		IsolatePython: isolatePython,
		Code:          runtime.NewCodeCache(cmp.Or(cfg.CSInvokerPool.Cache.CodeBytesMax, runtime.DefaultCodeCacheBytes)),
	}
	e.runner = runtime.New(wiring, deps.Runtimes.Build(wiring))
	if cfg.CSInvokerPool.Isolation.Mode == config.IsolationProcess {
		workers, err := e.newWorkers(wiring)
		if err != nil {
			return nil, fmt.Errorf("cs_invoker_pool.isolation.mode %q: %w", config.IsolationProcess, err)
		}
		e.workers = workers
	}
	return e, nil
}

// newWorkers starts the pool of processes that functions run in, which serve
// the functions with what wiring gives them.
func (e *Executor) newWorkers(wiring runtime.Wiring) (*worker.Pool, error) {
	isolation, caps := e.cfg.CSInvokerPool.Isolation, e.cfg.CSInvokerPool.Limits
	spareMin, spare := e.cfg.CSInvokerPool.Spares()
	keep := config.DefaultIsolationKeep
	if isolation.Keep != nil {
		keep = *isolation.Keep
	}
	return worker.New(worker.Config{
		Spare: spare, SpareMin: spareMin, Keep: keep, KV: wiring.KV, CodeQ: wiring.CodeQ, Cadence: wiring.Cadence, Invoker: wiring.Invoker,
		MaxResultBytes: caps.MaxResultBytes, MaxErrorBytes: caps.MaxErrorBytes, MaxLogBytes: caps.MaxLogBytes,
		IsolatePython:         wiring.IsolatePython,
		CodeCacheBytes:        e.cfg.CSInvokerPool.Cache.CodeBytesMax,
		ParentActivationHosts: e.cfg.CSInvokerPool.ParentActivationHosts, Logger: e.logger,
		Started: e.metrics.FunctionProcess,
		Stopped: e.metrics.FunctionStopped,
	})
}

// pythonIsolation says whether the invoker runs each cs-python interpreter in
// namespaces of its own, as cs_invoker_pool.isolation.python says, and what
// it warns of at start when it does not. A Config built in code that says
// nothing runs them as the user of the invoker; Load gives a configuration
// file that says nothing the namespaces.
func pythonIsolation(pool config.InvokerPool) (isolate bool, warning string) {
	switch pool.Isolation.Python {
	case config.PythonIsolationNamespaces:
		return true, ""
	case config.PythonIsolationNone:
		return false, "cs_invoker_pool.isolation.python is none: cs-python functions run as the user of the server, " +
			"and read what it reads, the processes of other functions among it; for installations that run only code they trust"
	}
	return false, ""
}

// Close ends what the executor keeps running besides its invocations: the
// spare processes for functions.
func (e *Executor) Close() {
	if e.workers != nil {
		e.workers.Close()
	}
}

// Invoke runs one invocation and returns its outcome.
//
// With a caller waiting (req.CallerWaits) nothing is queued: an invoker at
// one of its limits refuses with an error that the caller sees as 429, the
// function is interrupted when ctx ends, and the activation is recorded in
// one write after the function returned. Work that nobody waits for runs
// when there is room for it, and fails with invocation.ErrNoRoom at once
// when its tenant or its function has none, for its consumer to offer it
// again later. Its activation is recorded when it starts, so that a second
// delivery of the same work finds it.
//
// An invocation whose activation already finished is answered with the
// stored outcome instead of another run.
func (e *Executor) Invoke(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
	result, _, err := e.execute(ctx, req)
	return result, err
}

// execute is Invoke, and also reports whether the function ran now: false
// means that the outcome is the one another run produced, an earlier one
// that stored it or one in progress in this process.
func (e *Executor) execute(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, bool, error) {
	return e.flights.Do(ctx, req.Tenant, req.ActivationID, func() (domain.InvocationResult, bool, error) {
		return e.executeAlone(ctx, req)
	})
}

// executeAlone takes an invocation through its steps: it is admitted, what
// it names is resolved, its activation begins, what the function needs is
// prepared, the function runs, and the outcome is recorded. The time of
// each step is a stage of the invocation (observability.Stages).
func (e *Executor) executeAlone(ctx context.Context, req domain.InvocationRequest) (_ domain.InvocationResult, _ bool, err error) {
	ctx, inv := e.stages.Begin(ctx, req)
	defer func() { inv.End(err) }()
	if err := invocation.Validate(req); err != nil {
		return domain.InvocationResult{}, false, err
	}
	admitCtx, admitted := inv.Stage(ctx, observability.StageAdmission)
	release, err := e.admit(admitCtx, req)
	admitted(err)
	if err != nil {
		return domain.InvocationResult{}, false, err
	}
	defer release()
	defer e.metrics.Admitted(req.Tenant)()

	j, stored, done, err := e.resolve(ctx, inv, req)
	if done || err != nil {
		return stored, false, err
	}
	admitCtx, admitted = inv.Stage(ctx, observability.StageAdmission)
	leave, err := e.enterVersion(admitCtx, j)
	admitted(err)
	if err != nil {
		return domain.InvocationResult{}, false, err
	}
	defer leave()
	return e.runAdmitted(ctx, inv, j, leave)
}

// runAdmitted prepares, runs and records an invocation that holds its
// places. leave gives up the place among the copies of the function.
func (e *Executor) runAdmitted(ctx context.Context, inv *observability.Invocation, j *job, leave func()) (domain.InvocationResult, bool, error) {
	prepareCtx, prepared := inv.Stage(ctx, observability.StagePrepare)
	stored, done, err := e.begin(prepareCtx, j)
	if !done && err == nil {
		err = e.prepare(prepareCtx, j)
	}
	prepared(err)
	if done || err != nil {
		return stored, false, err
	}
	// A function whose log is live has its lines written while it runs;
	// the writer stops with the function, before the record, which holds
	// the whole log.
	live := e.startLiveLog(ctx, j)
	out, err := e.run(e.functionContext(ctx, j), inv, j.code.Bundle, j.req, j.target.Version, j.env, j.egress, liveSink(live, j.env))
	live.Close()
	if err != nil {
		return domain.InvocationResult{}, false, err
	}
	// A process that was ended did not say which runtime it ran. The bundle
	// does.
	if out.Runtime == "" {
		out.Runtime = runtimeOfBundle(j.code.Bundle)
	}
	inv.Outcome(out.Runtime, out.Status)
	// max_concurrency limits how many copies of the function run. The next
	// one need not wait until the outcome of this one is written.
	leave()
	recordCtx, recorded := inv.Stage(ctx, observability.StageRecord)
	result, err := e.record(recordCtx, j, out)
	recorded(err)
	if err != nil {
		return domain.InvocationResult{}, false, err
	}
	return result, true, nil
}
