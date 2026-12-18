// Package invoker is the role that runs functions. Its Executor admits an
// invocation, runs it and records what happened, for two kinds of caller:
// the roles that have somebody waiting for the answer, which call Invoke
// directly or through the internal HTTP endpoint, and the consumers of this
// role, which take from codeQ the work that nobody waits for.
package invoker

import (
	"context"
	stderrors "errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	// The cs-python and cs-wasm adapter packages register placeholder
	// runners at init() so the runtime names are known. New replaces both
	// with runners wired to the real store, publisher and configured limits.
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
)

// recordTimeout bounds the write that records an invocation whose caller
// went away while the function ran.
const recordTimeout = 10 * time.Second

// Executor runs functions.
type Executor struct {
	cfg            config.Config
	store          persistence.Provider
	broker         messaging.Provider
	runner         *runtime.Runner
	logger         *observability.Logger
	inflight       chan struct{}
	tenantInflight *tenantInflight
	samplers       *samplerCache
	clock          func() time.Time
	bundles        *bundleCache
	// secretsProvider resolves VersionConfig.Secrets references at
	// activation start so the runtime can expose them via cs.env.get.
	secretsProvider secrets.Provider
	// installation recognizes the other processes of this installation on
	// the internal endpoint. It is nil in an Executor that serves none.
	installation *invoke.Installation

	mu          sync.Mutex
	versionSems map[string]chan struct{}
	// flights holds the activations this process is running, so that the
	// same invocation arriving twice at once runs once.
	flights map[string]*flight

	retryMetrics *retryMetrics
	metrics      *observability.Metrics
	// defaultRetryPolicy applies to the invocations that nobody waits for.
	// It comes from cs_invoker_pool.retry.
	defaultRetryPolicy api.RetryPolicy
}

var _ invoke.Invoker = (*Executor)(nil)

// New builds the executor of this process from the shared dependencies.
func New(deps roles.Deps) (*Executor, error) {
	cfg := deps.Config
	installation, err := invoke.NewInstallation(cfg)
	if err != nil {
		return nil, err
	}
	e := &Executor{
		cfg:                cfg,
		store:              deps.Store,
		broker:             deps.Broker,
		secretsProvider:    deps.Secrets,
		installation:       installation,
		logger:             observability.NewLogger("cs-invoker"),
		inflight:           make(chan struct{}, max(1, cfg.CSInvokerPool.Workers.MaxInflight)),
		tenantInflight:     newTenantInflight(tenantInflightCapacity()),
		samplers:           newSamplerCache(),
		clock:              time.Now,
		bundles:            newBundleCache(cfg.CSInvokerPool.Cache.BundlesMax, cfg.CSInvokerPool.Cache.BytesMax),
		versionSems:        make(map[string]chan struct{}),
		flights:            make(map[string]*flight),
		retryMetrics:       &retryMetrics{},
		metrics:            deps.Metrics,
		defaultRetryPolicy: defaultRetryPolicyFromConfig(cfg),
	}
	e.exposeCounts()
	functionKV := runtimeKV{store: deps.Store}
	functionPublisher := newRuntimePublisher(deps.Broker, cfg)
	caps := cfg.CSInvokerPool.Limits
	e.runner = runtime.NewRunner(functionKV, functionPublisher, caps.MaxResultBytes, caps.MaxErrorBytes, caps.MaxLogBytes)
	registerRuntimeAdapters(functionKV, functionPublisher, caps.MaxResultBytes, caps.MaxErrorBytes, caps.MaxLogBytes)
	return e, nil
}

// Invoke runs one invocation and returns its outcome.
//
// With a caller waiting (req.CallerWaits) nothing is queued: an invoker at
// one of its limits refuses with an error that the caller sees as 429, the
// function is interrupted when ctx ends, and the activation is recorded in
// one write after the function returned. Work that nobody waits for takes a
// place when there is one, and its activation is recorded when it starts,
// so that a second delivery of the same work finds it.
//
// An invocation whose activation already finished is answered with the
// stored outcome instead of another run.
func (e *Executor) Invoke(ctx context.Context, req api.InvocationRequest) (api.InvocationResult, error) {
	result, _, err := e.execute(ctx, req)
	return result, err
}

// flight is an activation in progress and, once done is closed, its outcome.
type flight struct {
	done   chan struct{}
	result api.InvocationResult
	err    error
}

// startedAt reads, from the record of an activation, when its run began.
func (e *Executor) startedAt(ctx context.Context, tenant, activationID string) int64 {
	rec, err := e.store.GetActivation(ctx, tenant, activationID)
	if err != nil {
		return 0
	}
	return rec.StartMS
}

// execute is Invoke, and also reports whether the function ran now: false
// means that the outcome is the one another run produced, an earlier one
// that stored it or one in progress in this process.
func (e *Executor) execute(ctx context.Context, req api.InvocationRequest) (api.InvocationResult, bool, error) {
	// The same invocation twice at once, as two requests with one
	// Idempotency-Key are: the second waits for the first and shares its
	// outcome. The record of a finished activation serves those that come
	// later, and the invocations of other processes.
	key := req.Tenant + "\x00" + req.ActivationID
	e.mu.Lock()
	if running, ok := e.flights[key]; ok && req.ActivationID != "" {
		e.mu.Unlock()
		select {
		case <-running.done:
			return running.result, false, running.err
		case <-ctx.Done():
			return api.InvocationResult{}, false, ctx.Err()
		}
	}
	own := &flight{done: make(chan struct{})}
	if e.flights == nil {
		e.flights = make(map[string]*flight)
	}
	e.flights[key] = own
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		delete(e.flights, key)
		e.mu.Unlock()
		close(own.done)
	}()
	result, ran, err := e.executeAlone(ctx, req)
	own.result, own.err = result, err
	return result, ran, err
}

func (e *Executor) executeAlone(ctx context.Context, req api.InvocationRequest) (api.InvocationResult, bool, error) {
	if req.ActivationID == "" || req.RequestID == "" || req.Tenant == "" || req.Namespace == "" || req.Ref.Function == "" {
		return api.InvocationResult{}, false, cserrors.New(cserrors.CSValidationFailed, "an invocation needs an activation, a request, a tenant, a namespace and a function")
	}
	waits := req.CallerWaits()
	release, err := e.admit(ctx, req, waits)
	if err != nil {
		return api.InvocationResult{}, false, err
	}
	defer release()
	defer e.metrics.Admitted(req.Tenant)()

	finished, existing, err := e.store.IsActivationTerminal(ctx, req.Tenant, req.ActivationID)
	if err != nil {
		return api.InvocationResult{}, false, err
	}
	if finished {
		return storedResult(req, existing), false, nil
	}

	version, err := e.store.ResolveVersion(ctx, req.Tenant, req.Namespace, req.Ref.Function, req.Ref.Alias, req.Ref.Version)
	if err != nil {
		return api.InvocationResult{}, false, err
	}
	req.Ref.Version = version
	versionMeta, err := e.store.GetVersion(ctx, req.Tenant, req.Namespace, req.Ref.Function, version)
	if err != nil {
		return api.InvocationResult{}, false, err
	}
	bundleBytes, cold, err := e.bundle(ctx, req, versionMeta.SHA256)
	if err != nil {
		return api.InvocationResult{}, false, err
	}
	// E5.02: re-verify the publish-time signature when one is persisted
	// on the version record. Versions published before E5.02
	// (Signature == nil) are accepted for backward compatibility.
	if versionMeta.Signature != nil {
		if err := verifyInvokeSignature(ctx, e.store, versionMeta, req); err != nil {
			return api.InvocationResult{}, false, err
		}
	}
	leaveVersion, err := e.enterVersion(ctx, req, versionMeta.Config.MaxConcurrency)
	if err != nil {
		return api.InvocationResult{}, false, err
	}
	defer leaveVersion()
	if !waits {
		// Work from a queue gets its whole timeout from the moment it starts,
		// however long it waited.
		req.DeadlineMS = e.clock().Add(time.Duration(versionMeta.Config.TimeoutMS) * time.Millisecond).UnixMilli()
	}

	activation := api.ActivationRecord{
		ActivationID:    req.ActivationID,
		Tenant:          req.Tenant,
		Namespace:       req.Namespace,
		Function:        req.Ref.Function,
		Ref:             req.Ref,
		Trigger:         req.Trigger,
		Status:          "running",
		StartMS:         e.clock().UnixMilli(),
		RequestID:       req.RequestID,
		ResolvedVersion: version,
	}
	actTTL := e.activationTTL()

	// Stamp parent/root activation IDs for agent decision-tree tracing (E7.01).
	// When the trigger carries parent_activation_id (set by the gateway after
	// reading X-CS-Parent-Activation), inherit the parent's root if known.
	// Otherwise this is a root activation whose RootActivationID equals its
	// own ID. See docs/14-observability.md.
	resolveTraceParent(ctx, e.store, &activation)

	// E7.02: ask the sampler whether to persist this activation at all,
	// keep only a skeleton row, or keep everything in full. See
	// docs/14-observability.md for the contract.
	decider := e.sampler(req.Trigger)
	samplingMeta := samplingMetaFromRequest(req)
	initialDecision := decider.OnStart(samplingMeta)
	activation.SamplingDecision = initialDecision.Reason
	recorded := initialDecision.PersistFull || initialDecision.Skeleton
	if recorded && !waits {
		started, err := e.store.StartActivation(ctx, activation, actTTL)
		if err != nil {
			return api.InvocationResult{}, false, err
		}
		if !started {
			// Another delivery of this work finished it since the check above.
			existing, err := e.store.GetActivation(ctx, req.Tenant, req.ActivationID)
			if err != nil {
				return api.InvocationResult{}, false, err
			}
			return storedResult(req, existing), false, nil
		}
	}
	if activation.ParentActivationID != "" {
		if err := e.store.AppendActivationChild(ctx, activation.Tenant, activation.ParentActivationID, activation.ActivationID, actTTL); err != nil && e.logger != nil {
			// Best-effort: the tree index is observability-only, so log and
			// continue rather than failing the invocation.
			e.logger.Warn(ctx, "failed to append activation child: "+err.Error())
		}
	}

	// Tag the runtime context with the current activation ID so the cs-js
	// egress shim (cs.http.fetch) can inject X-CS-Parent-Activation on
	// outbound HTTP calls without each handler threading the value through.
	execCtx := observability.WithParent(ctx, activation.ActivationID)
	// E6.01: resolve secret material after the bundle was verified, so a
	// tampered bundle never triggers a vault fetch, and before user code
	// runs, so a missing secret fails the activation with
	// CS_SECRET_NOT_FOUND. See docs/15-security.md "Secrets".
	envVars, secretErr := e.resolveSecrets(execCtx, req, versionMeta.Config.Secrets)
	if secretErr != nil {
		return api.InvocationResult{}, false, secretErr
	}
	execCtx = runtime.WithEnv(execCtx, envVars)
	// E6.02: the tenant's egress allowlist. See docs/15-security.md
	// "Network egress".
	if matcher := e.loadEgressMatcher(ctx, req.Tenant); matcher != nil {
		execCtx = runtime.WithEgressMatcher(execCtx, matcher)
	}
	out := e.safeExecute(execCtx, bundleBytes, req)
	e.metrics.Invocation(req.Tenant, req.Namespace, req.Ref.Function, req.Trigger.Type, out.Runtime, out.Status, time.Duration(out.DurationMS)*time.Millisecond)
	if cold {
		e.metrics.ColdStart(out.Runtime)
	}
	// max_concurrency limits how many copies of the function run. The next one
	// need not wait until the outcome of this one is written.
	leaveVersion()
	// The runtime has already truncated to limits.MaxResultBytes /
	// MaxLogBytes; the sentinel header lets callers detect it. See
	// docs/26-capacity-and-limits.md.
	if out.Truncated {
		out.Result = annotateTruncatedResult(out.Result)
		if e.logger != nil {
			e.logger.Warn(ctx, "activation truncated tenant="+req.Tenant+
				" activation_id="+req.ActivationID+
				" code="+string(cserrors.CSResultTooLarge))
		}
	}
	// E7.02: tail samplers may promote a skeleton to a full record when the
	// outcome matches an error/slow rule.
	finalDecision := decider.OnComplete(samplingMeta, observability.SamplingOutcome{
		Status:     out.Status,
		DurationMS: out.DurationMS,
	}, initialDecision)

	terminal := activation
	terminal.Status = out.Status
	terminal.EndMS = e.clock().UnixMilli()
	terminal.DurationMS = out.DurationMS
	terminal.SamplingDecision = finalDecision.Reason
	if finalDecision.PersistFull {
		terminal.Error = out.Error
		terminal.Result = out.Result
		terminal.ResultTruncated = out.Truncated
	}
	var logs []string
	if finalDecision.PersistLogs {
		logs = out.Logs
		// The runtime cut the log at limits.MaxLogBytes. Readers (CLI,
		// dashboards) find a stable marker at its end.
		if out.Truncated && len(logs) > 0 {
			logs = append(logs, "[warn] "+string(cserrors.CSLogLimitExceeded))
		}
	}
	if recorded {
		if err := e.record(ctx, terminal, logs, actTTL, waits); err != nil {
			return api.InvocationResult{}, false, err
		}
	}
	return api.InvocationResult{
		ActivationID: req.ActivationID,
		RequestID:    req.RequestID,
		Status:       out.Status,
		DurationMS:   out.DurationMS,
		Result:       out.Result,
		Error:        out.Error,
	}, true, nil
}

// record makes the outcome of an activation durable. The caller of Invoke
// gets its answer only after this, so what it was told can be read back.
func (e *Executor) record(ctx context.Context, terminal api.ActivationRecord, logs []string, ttl time.Duration, waits bool) error {
	// The function ran. Its record does not depend on whether the caller is
	// still there.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	if waits {
		return e.store.RecordActivation(ctx, terminal, logs, ttl)
	}
	updated, err := e.store.CompleteActivation(ctx, terminal, ttl)
	if err != nil {
		return err
	}
	if !updated {
		return cserrors.New(cserrors.CSStorageCASFailed, "activation state changed concurrently")
	}
	return e.store.SaveActivationLogs(ctx, terminal.Tenant, terminal.ActivationID, logs, ttl)
}

func (e *Executor) activationTTL() time.Duration {
	return time.Duration(e.cfg.CSControl.Limits.ActTTLSeconds) * time.Second
}

// storedResult is the outcome of an activation that already finished.
func storedResult(req api.InvocationRequest, existing api.ActivationRecord) api.InvocationResult {
	return api.InvocationResult{
		ActivationID: existing.ActivationID,
		RequestID:    req.RequestID,
		Status:       existing.Status,
		DurationMS:   existing.DurationMS,
		Result:       existing.Result,
		Error:        existing.Error,
	}
}

// admit takes a place in the invoker and in the tenant's share of it. A
// caller that waits is refused when there is none; other work waits for one.
func (e *Executor) admit(ctx context.Context, req api.InvocationRequest, waits bool) (release func(), err error) {
	if waits {
		select {
		case e.inflight <- struct{}{}:
		default:
			e.metrics.Refused("invoker")
			return nil, cserrors.New(cserrors.CSConcurrencyLimit, "the invoker runs as many functions as it is allowed to")
		}
	} else {
		select {
		case e.inflight <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	leave := func() { <-e.inflight }
	if e.tenantInflight == nil {
		return leave, nil
	}
	var leaveTenant func()
	if waits {
		leaveTenant, err = e.tenantInflight.acquireSync(req.Tenant)
		if err != nil {
			e.metrics.Refused("tenant")
			if e.logger != nil {
				e.logger.Warn(ctx, "tenant inflight rejection tenant="+req.Tenant+" trigger="+req.Trigger.Type)
			}
		}
	} else {
		leaveTenant, err = e.tenantInflight.acquireAsync(ctx, req.Tenant)
	}
	if err != nil {
		leave()
		return nil, err
	}
	return func() { leaveTenant(); leave() }, nil
}

// enterVersion takes one of the max_concurrency places of a function
// version, waiting in line until ctx ends or, for a caller that waits, until
// the deadline of its invocation. The returned function may be called more
// than once.
func (e *Executor) enterVersion(ctx context.Context, req api.InvocationRequest, maxConcurrency int) (leave func(), err error) {
	sem := e.versionSemaphore(req, max(1, maxConcurrency))
	if req.CallerWaits() && req.DeadlineMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.UnixMilli(req.DeadlineMS))
		defer cancel()
	}
	select {
	case sem <- struct{}{}:
		return sync.OnceFunc(func() { <-sem }), nil
	case <-ctx.Done():
		if req.CallerWaits() {
			e.metrics.Refused("function")
			return nil, cserrors.New(cserrors.CSConcurrencyLimit, "the function ran max_concurrency times until this invocation gave up waiting")
		}
		return nil, ctx.Err()
	}
}

// bundle returns the code of a version. Bundles are named by their digest, so
// one that was read and checked is kept for the next invocation.
//
// cold reports that the bundle had to be read.
func (e *Executor) bundle(ctx context.Context, req api.InvocationRequest, sha256 string) (raw []byte, cold bool, err error) {
	if cached, ok := e.bundles.get(sha256); ok {
		return cached, false, nil
	}
	raw, err = e.store.GetBundle(ctx, req.Tenant, req.Namespace, req.Ref.Function, sha256)
	if err != nil {
		return nil, true, err
	}
	if !bundle.VerifySHA256(raw, sha256) {
		return nil, true, cserrors.New(cserrors.CSValidationFailed, "bundle sha mismatch")
	}
	e.bundles.put(sha256, raw)
	return raw, true, nil
}

// exposeCounts serves, as metrics, the counts that the executor keeps itself.
func (e *Executor) exposeCounts() {
	e.metrics.Observe("cs_invoker_cache_items", "Bundles the invoker keeps at hand.", false, func() float64 {
		items, _ := e.bundles.size()
		return float64(items)
	})
	e.metrics.Observe("cs_invoker_cache_bytes", "Bytes of the bundles the invoker keeps at hand.", false, func() float64 {
		_, bytes := e.bundles.size()
		return float64(bytes)
	})
	e.metrics.Observe("cs_invoke_retry_total", "Failed attempts of queued work that will be repeated.", true, func() float64 {
		return float64(e.retryMetrics.retry.Load())
	})
	e.metrics.Observe("cs_invoke_retry_success_total", "Queued work that succeeded after a failed attempt.", true, func() float64 {
		return float64(e.retryMetrics.retrySuccess.Load())
	})
	e.metrics.Observe("cs_invoke_dlq_total", "Queued work that failed for good and was dead-lettered.", true, func() float64 {
		return float64(e.retryMetrics.dlq.Load())
	})
}

// tenantInflightCapacity returns the per-tenant inflight cap. It is
// independent of the global worker pool capacity: a single tenant must not
// be able to exhaust the pool for everyone else. The CS_INVOKER_TENANT_INFLIGHT
// env var allows an operator override without a config-schema change. See
// docs/26-capacity-and-limits.md.
func tenantInflightCapacity() int {
	if v := os.Getenv("CS_INVOKER_TENANT_INFLIGHT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return limits.DefaultTenantMaxInflight
}

// sampler returns the Decider for the supplied trigger. It lazily
// constructs samplers per normalized policy so stateful samplers (head)
// keep their per-minute counters across invocations.
func (e *Executor) sampler(trigger api.Trigger) observability.Decider {
	if e.samplers == nil {
		e.samplers = newSamplerCache()
	}
	return e.samplers.deciderFor(trigger, e.clock)
}

func (e *Executor) versionSemaphore(req api.InvocationRequest, maxConcurrency int) chan struct{} {
	key := fmt.Sprintf("%s:%s:%s:%d", req.Tenant, req.Namespace, req.Ref.Function, req.Ref.Version)
	e.mu.Lock()
	defer e.mu.Unlock()
	if sem, ok := e.versionSems[key]; ok {
		return sem
	}
	sem := make(chan struct{}, max(1, maxConcurrency))
	e.versionSems[key] = sem
	return sem
}

// resolveSecrets fetches the values the version's configuration names.
func (e *Executor) resolveSecrets(ctx context.Context, req api.InvocationRequest, refs []string) (map[string]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if e.secretsProvider == nil {
		return nil, cserrors.New(cserrors.CSSecretUnavailable, "secrets provider not configured")
	}
	out := make(map[string]string, len(refs))
	for _, raw := range refs {
		ref, err := secrets.ParseRef(raw)
		if err != nil {
			return nil, cserrors.Wrap(cserrors.CSValidationFailed, "invalid secret reference", err)
		}
		value, err := e.secretsProvider.Get(ctx, req.Tenant, ref)
		if err != nil {
			var cserr *cserrors.CSError
			if stderrors.As(err, &cserr) {
				return nil, cserr
			}
			return nil, cserrors.Wrap(cserrors.CSSecretUnavailable, "secret resolution failed for "+ref.Name, err)
		}
		out[ref.Name] = value
	}
	return out, nil
}

var denyAllEgress = mustCompileEgress(egress.Policy{DefaultDeny: true})

func mustCompileEgress(p egress.Policy) *egress.Matcher {
	m, err := egress.Compile(p)
	if err != nil {
		panic(err)
	}
	return m
}

// loadEgressMatcher returns the tenant's egress policy, nil when the tenant
// has none, and a policy that denies everything when the tenant has one that
// cannot be read or compiled.
func (e *Executor) loadEgressMatcher(ctx context.Context, tenant string) *egress.Matcher {
	if e == nil || e.store == nil || strings.TrimSpace(tenant) == "" {
		return nil
	}
	apiPolicy, err := e.store.GetEgressPolicy(ctx, tenant)
	if err != nil {
		var csErr *cserrors.CSError
		if stderrors.As(err, &csErr) && csErr.Code == cserrors.CSValidationFailed {
			return nil
		}
		if e.logger != nil {
			e.logger.Warn(ctx, "egress policy unreadable, denying all egress tenant="+tenant+": "+err.Error())
		}
		return denyAllEgress
	}
	matcher, err := egress.Compile(egress.Policy{
		AllowedHosts: apiPolicy.AllowedHosts,
		AllowedCIDRs: apiPolicy.AllowedCIDRs,
		DeniedHosts:  apiPolicy.DeniedHosts,
		DefaultDeny:  apiPolicy.DefaultDeny,
	})
	if err != nil {
		if e.logger != nil {
			e.logger.Warn(ctx, "egress policy invalid, denying all egress tenant="+tenant+": "+err.Error())
		}
		return denyAllEgress
	}
	return matcher
}

// safeExecute runs the function and turns a panic of the runtime into a
// failed invocation: one function must not take down the invoker and every
// tenant's work with it.
func (e *Executor) safeExecute(ctx context.Context, bundleBytes []byte, req api.InvocationRequest) (out runtime.ExecutionOutput) {
	defer func() {
		if rec := recover(); rec != nil {
			if e.logger != nil {
				e.logger.Warn(ctx, fmt.Sprintf("runtime panic activation=%s tenant=%s: %v", req.ActivationID, req.Tenant, rec))
			}
			out = runtime.ExecutionOutput{
				Status:       "error",
				Error:        &api.InvocationError{Type: "RuntimePanic", Message: "the runtime failed while executing the function"},
				ResolvedCode: cserrors.CSRuntimeException,
			}
		}
	}()
	return e.runner.Execute(ctx, bundleBytes, req)
}

// registerRuntimeAdapters replaces the placeholder cs-wasm and cs-python
// runners with ones wired to the invoker's providers and limits.
func registerRuntimeAdapters(kv runtime.KVProvider, codeq runtime.CodeQProvider, maxResultBytes, maxErrorBytes, maxLogBytes int) {
	runtime.DefaultRegistry.Register(wasm.NewRunner(kv, codeq, maxResultBytes, maxErrorBytes, maxLogBytes))
	runtime.DefaultRegistry.Register(python.NewRunner(kv, codeq, maxResultBytes, maxErrorBytes, maxLogBytes))
}
