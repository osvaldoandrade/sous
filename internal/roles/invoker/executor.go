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
	"sync/atomic"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/activations"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/app/invocation/livelog"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/hostservices"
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
	// liveWrites are the writes about live logs that nobody waits for.
	liveWrites background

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

	// pythonProbe tries the isolation of cs-python at start; nil when the
	// runtimes have no cs-python to try. platform is what that isolation
	// depends on besides the configuration, and python what the try found.
	pythonProbe pythonProbe
	platform    pythonPlatform
	python      atomic.Pointer[pythonIsolation]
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
		platform:           currentPlatform(),
		liveLogs:           livelog.Options{MaxBytes: cfg.CSInvokerPool.Limits.MaxLogBytes, Metrics: deps.Metrics},
	}
	e.exposeCounts()
	functionKV := hostservices.NewKV(deps.Store)
	functionPublisher := hostservices.NewPublisher(deps.Broker, cfg)
	caps := cfg.CSInvokerPool.Limits
	wiring := runtime.Wiring{
		KV: functionKV, CodeQ: functionPublisher, Cadence: deps.CadenceHeartbeats, Invoker: e.functionCalls(),
		Workflows:      functionWorkflows(deps),
		MaxResultBytes: caps.MaxResultBytes, MaxErrorBytes: caps.MaxErrorBytes, MaxLogBytes: caps.MaxLogBytes,
		IsolatePython: isolatesPython(cfg.CSInvokerPool), PythonScratchMB: caps.PythonScratchMB,
		Code:    runtime.NewCodeCache(cmp.Or(cfg.CSInvokerPool.Cache.CodeBytesMax, runtime.DefaultCodeCacheBytes)),
		Bundles: openBundles(cfg.CSInvokerPool),
	}
	runtimes := deps.Runtimes.Build(wiring)
	e.runner = runtime.New(wiring, runtimes)
	e.pythonProbe = probeOf(runtimes)
	if cfg.CSInvokerPool.Isolation.Mode == config.IsolationProcess {
		workers, err := e.newWorkers(wiring)
		if err != nil {
			return nil, fmt.Errorf("cs_invoker_pool.isolation.mode %q: %w", config.IsolationProcess, err)
		}
		e.workers = workers
	}
	return e, nil
}

// functionWorkflows serves the calls of functions to the workflow API of
// Cadence from the frontend deps has, on the domains the configuration gives
// each tenant; nil, which fails such a call, when deps has no Cadence.
func functionWorkflows(deps roles.Deps) runtime.CadenceWorkflows {
	if deps.CadenceWorkflows == nil {
		return nil
	}
	return hostservices.NewWorkflows(deps.CadenceWorkflows, deps.Config.CSCadencePoller.TenantDomains)
}

// openBundles returns where the runtimes keep what they read from the bundles
// of the functions that run inside the invoker. The bundle cache gives every
// invocation of a version the same bytes, which the runtimes so read once;
// with the cache off every invocation comes with bytes of its own, read from
// the store, and keeping those open would hold them for nothing.
func openBundles(pool config.InvokerPool) *runtime.OpenBundles {
	if pool.Cache.BundlesMax <= 0 || pool.Cache.BytesMax <= 0 {
		return runtime.NewOpenBundles(0, 0)
	}
	return runtime.NewOpenBundles(runtime.DefaultOpenBundles, runtime.DefaultOpenBundleBytes)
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
		Workflows:      wiring.Workflows,
		MaxResultBytes: caps.MaxResultBytes, MaxErrorBytes: caps.MaxErrorBytes, MaxLogBytes: caps.MaxLogBytes,
		IsolatePython:         wiring.IsolatePython,
		PythonScratchMB:       wiring.PythonScratchMB,
		CodeCacheBytes:        e.cfg.CSInvokerPool.Cache.CodeBytesMax,
		ParentActivationHosts: e.cfg.CSInvokerPool.ParentActivationHosts, Logger: e.logger,
		Started: e.metrics.FunctionProcess,
		Stopped: e.metrics.FunctionStopped,
	})
}

// Close ends what the executor keeps running besides its invocations: the
// spare processes for functions, and the writes about live logs.
func (e *Executor) Close() {
	defer e.liveWrites.close()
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
		e.endLiveLog(ctx, j)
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
		e.endLiveLog(ctx, j)
		return domain.InvocationResult{}, false, err
	}
	return result, true, nil
}
