package main

import (
	"context"
	stderrors "errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/observability"
	_ "github.com/osvaldoandrade/sous/internal/plugins/drivers"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/registry"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	// The cs-python and cs-wasm adapter packages register placeholder
	// runners at init() so the runtime names are known. The invoker
	// replaces both in registerRuntimeAdapters with runners wired to the
	// real store, publisher and configured limits.
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
)

type invoker struct {
	cfg            config.Config
	store          persistence.Provider
	broker         messaging.Provider
	runner         *runtime.Runner
	logger         *observability.Logger
	inflight       chan struct{}
	tenantInflight *tenantInflight
	samplers       *samplerCache
	clock          func() time.Time
	// secretsProvider resolves VersionConfig.Secrets references at
	// activation start so the runtime can expose them via cs.env.get.
	// Always non-nil after main(): the registry returns the memory
	// driver by default when no operator config is supplied. Tests
	// substitute their own via newTestInvoker.
	secretsProvider secrets.Provider

	mu          sync.Mutex
	versionSems map[string]chan struct{}

	// retryMetrics owns the cs_invoke_retry_total / dlq_total / retry_success_total
	// counters described in docs/14-observability.md. They are atomic so the
	// dispatch retry loop stays lock-free across worker goroutines.
	retryMetrics *retryMetrics
	// dlqPublisher is the optional envelope-aware DLQ publisher injected by
	// tests (and by future production wiring once a tenant-DLQ topic schema
	// is added). When nil, dispatch falls back to broker.PublishDLQInvoke
	// with the bare original payload.
	dlqPublisher func(ctx context.Context, tenant string, envelope api.DLQEnvelope) error
	// defaultRetryPolicy is the operator-wide default applied to async
	// invocations whose trigger envelope does not embed an explicit policy.
	// Loaded from cs_invoker_pool.retry in the YAML config; falls back to
	// api.DefaultRetryPolicy when the YAML block is absent.
	defaultRetryPolicy api.RetryPolicy
}

func main() {
	var configPath string
	flag.StringVar(&configPath, "config", "config.yaml", "Path to config YAML")
	flag.Parse()

	cfg, err := config.Load(configPath)
	if err != nil {
		panic(err)
	}
	store, err := registry.NewPersistence(cfg)
	if err != nil {
		panic(err)
	}
	defer store.Close()
	broker, err := registry.NewMessaging(cfg)
	if err != nil {
		panic(err)
	}
	defer broker.Close()
	secretsProvider, err := registry.NewSecrets(cfg)
	if err != nil {
		panic(err)
	}
	defer secretsProvider.Close()

	inv := &invoker{
		cfg:                cfg,
		store:              store,
		broker:             broker,
		secretsProvider:    secretsProvider,
		logger:             observability.NewLogger("cs-invoker-pool"),
		inflight:           make(chan struct{}, max(1, cfg.CSInvokerPool.Workers.MaxInflight)),
		tenantInflight:     newTenantInflight(tenantInflightCapacity()),
		samplers:           newSamplerCache(),
		clock:              time.Now,
		versionSems:        make(map[string]chan struct{}),
		retryMetrics:       &retryMetrics{},
		defaultRetryPolicy: defaultRetryPolicyFromConfig(cfg),
	}
	functionKV := runtimeKV{store: store}
	functionPublisher := newRuntimePublisher(broker, cfg)
	limits := cfg.CSInvokerPool.Limits
	inv.runner = runtime.NewRunner(functionKV, functionPublisher, limits.MaxResultBytes, limits.MaxErrorBytes, limits.MaxLogBytes)
	registerRuntimeAdapters(functionKV, functionPublisher, limits.MaxResultBytes, limits.MaxErrorBytes, limits.MaxLogBytes)

	if err := inv.run(); err != nil {
		panic(err)
	}
}

func (i *invoker) run() error {
	go i.serveHTTP()

	threads := max(1, i.cfg.CSInvokerPool.Workers.Threads)
	var wg sync.WaitGroup
	ctx := context.Background()
	for n := 0; n < threads; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				err := i.broker.ConsumeInvocations(ctx, func(env messaging.Envelope, req api.InvocationRequest) error {
					// dispatch wraps handleInvocation with the trigger-level
					// retry+DLQ policy from internal/api.RetryPolicy. See
					// cmd/cs-invoker-pool/retry.go and docs/02-requirements.md
					// "Retry & DLQ" for the contract.
					return i.dispatch(ctx, env, req)
				})
				if err != nil {
					i.logger.Error(context.Background(), "consumer failed: "+err.Error())
					time.Sleep(500 * time.Millisecond)
					continue
				}
				// Keep workers alive on unexpected consumer returns.
				i.logger.Error(context.Background(), "consumer stopped without error; restarting")
				time.Sleep(500 * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	return nil
}

func (i *invoker) serveHTTP() {
	mux := http.NewServeMux()
	mux.Handle("/metrics", observability.MetricsHandler(prometheus.NewRegistry()))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		err := i.store.Ping(r.Context())
		if err == nil {
			err = i.broker.Ping(r.Context())
		}
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(err.Error()))
			return
		}
		_, _ = w.Write([]byte("ready"))
	})
	_ = http.ListenAndServe(i.cfg.CSInvokerPool.HTTP.Addr, mux)
}

// handleInvocation is the v0.1 single-attempt dispatch path. It is kept as
// the canonical name for backwards compatibility with tests and existing
// call sites; new retry-aware callers should use executeOnce so they can
// inspect the published result and feed it back to the retry policy.
func (i *invoker) handleInvocation(ctx context.Context, env messaging.Envelope, req api.InvocationRequest) error {
	_, err := i.executeOnce(ctx, env, req)
	return err
}

// executeOnce runs exactly one invocation attempt and returns the result it
// published (zero-value when the request failed validation and
// went straight to DLQ). The retry wrapper in dispatch() consults the result
// to decide whether to retry, exhaust to DLQ, or stop.
func (i *invoker) executeOnce(ctx context.Context, env messaging.Envelope, req api.InvocationRequest) (api.InvocationResult, error) {
	_ = env
	if req.ActivationID == "" || req.RequestID == "" || req.Tenant == "" || req.Namespace == "" || req.Ref.Function == "" {
		_ = i.broker.PublishDLQInvoke(ctx, req.Tenant, req)
		return api.InvocationResult{}, nil
	}
	select {
	case i.inflight <- struct{}{}:
	case <-ctx.Done():
		return api.InvocationResult{}, ctx.Err()
	}
	defer func() { <-i.inflight }()

	// Per-tenant inflight quota. HTTP-triggered (sync) invokes must fail
	// fast with CS_TENANT_INFLIGHT_LIMIT so the gateway can surface 429;
	// queued (async) invokes wait until a slot is available. See
	// docs/26-capacity-and-limits.md for the contract.
	if i.tenantInflight != nil {
		release, err := i.acquireTenantInflight(ctx, req)
		if err != nil {
			return api.InvocationResult{}, err
		}
		defer release()
	}

	isTerminal, existing, err := i.store.IsActivationTerminal(ctx, req.Tenant, req.ActivationID)
	if err != nil {
		return api.InvocationResult{}, err
	}
	if isTerminal {
		return i.answerFinished(ctx, req, existing)
	}

	// Whoever waited gave up at the deadline and was told so. Running the
	// function now would act on a request that already failed for its caller,
	// who may have repeated it.
	if req.CallerWaits() && req.DeadlineMS > 0 && time.Now().UnixMilli() > req.DeadlineMS {
		if i.logger != nil {
			i.logger.Warn(ctx, "invocation dropped, its caller stopped waiting before it could start tenant="+req.Tenant+" activation_id="+req.ActivationID)
		}
		expired := api.InvocationResult{
			ActivationID: req.ActivationID,
			RequestID:    req.RequestID,
			Status:       "timeout",
			Error:        &api.InvocationError{Type: "DeadlineExceeded", Message: "the invocation was still queued at its deadline"},
		}
		return expired, i.broker.PublishResult(ctx, req.Tenant, expired)
	}

	version, err := i.store.ResolveVersion(ctx, req.Tenant, req.Namespace, req.Ref.Function, req.Ref.Alias, req.Ref.Version)
	if err != nil {
		return api.InvocationResult{}, err
	}
	req.Ref.Version = version

	versionMeta, err := i.store.GetVersion(ctx, req.Tenant, req.Namespace, req.Ref.Function, version)
	if err != nil {
		return api.InvocationResult{}, err
	}
	bundleBytes, err := i.store.GetBundle(ctx, req.Tenant, req.Namespace, req.Ref.Function, versionMeta.SHA256)
	if err != nil {
		return api.InvocationResult{}, err
	}
	if !bundle.VerifySHA256(bundleBytes, versionMeta.SHA256) {
		return api.InvocationResult{}, cserrors.New(cserrors.CSValidationFailed, "bundle sha mismatch")
	}
	// E5.02: re-verify the publish-time signature when one is persisted
	// on the version record. Versions published before E5.02
	// (Signature == nil) are accepted for backward compatibility.
	if versionMeta.Signature != nil {
		if err := verifyInvokeSignature(ctx, i.store, versionMeta, req); err != nil {
			return api.InvocationResult{}, err
		}
	}
	sem := i.versionSemaphore(req, max(1, versionMeta.Config.MaxConcurrency))
	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		return api.InvocationResult{}, ctx.Err()
	}
	leaveVersion := sync.OnceFunc(func() { <-sem })
	defer leaveVersion()

	start := time.Now().UnixMilli()
	activation := api.ActivationRecord{
		ActivationID:    req.ActivationID,
		Tenant:          req.Tenant,
		Namespace:       req.Namespace,
		Function:        req.Ref.Function,
		Ref:             req.Ref,
		Trigger:         req.Trigger,
		Status:          "running",
		StartMS:         start,
		RequestID:       req.RequestID,
		ResolvedVersion: version,
	}
	actTTL := time.Duration(i.cfg.CSControl.Limits.ActTTLSeconds) * time.Second

	// Stamp parent/root activation IDs for agent decision-tree tracing (E7.01).
	// When the trigger carries parent_activation_id (set by the gateway after
	// reading X-CS-Parent-Activation), inherit the parent's root if known.
	// Otherwise this is a root activation whose RootActivationID equals its
	// own ID. See docs/14-observability.md.
	resolveTraceParent(ctx, i.store, &activation)

	// E7.02: ask the sampler whether to persist this activation at all,
	// keep only a skeleton row, or keep everything in full. Skipped
	// activations bypass StartActivation entirely; tail-sampled
	// activations write the standard running row but withhold logs +
	// result blob unless OnComplete promotes them. See
	// docs/14-observability.md for the contract.
	decider := i.sampler(req.Trigger)
	samplingMeta := samplingMetaFromRequest(req)
	initialDecision := decider.OnStart(samplingMeta)
	activation.SamplingDecision = initialDecision.Reason
	recorded := initialDecision.PersistFull || initialDecision.Skeleton
	if recorded {
		started, err := i.store.StartActivation(ctx, activation, actTTL)
		if err != nil {
			return api.InvocationResult{}, err
		}
		if !started {
			// Another delivery of this invocation finished it since the check
			// above.
			existing, err := i.store.GetActivation(ctx, req.Tenant, req.ActivationID)
			if err != nil {
				return api.InvocationResult{}, err
			}
			return i.answerFinished(ctx, req, existing)
		}
	}
	if activation.ParentActivationID != "" {
		if err := i.store.AppendActivationChild(ctx, activation.Tenant, activation.ParentActivationID, activation.ActivationID, actTTL); err != nil && i.logger != nil {
			// Best-effort: the tree index is observability-only, so log and
			// continue rather than failing the invocation.
			i.logger.Warn(ctx, "failed to append activation child: "+err.Error())
		}
	}

	// Tag the runtime context with the current activation ID so the cs-js
	// egress shim (cs.http.fetch) can inject X-CS-Parent-Activation on
	// outbound HTTP calls without each handler threading the value through.
	// See internal/runtime/runner.go and docs/14-observability.md.
	execCtx := observability.WithParent(ctx, activation.ActivationID)
	// E6.01: resolve secret material from the configured external
	// provider and stamp it onto the context so the runtime can expose
	// it via cs.env.get(name). Resolution happens after the bundle SHA
	// has been verified so a tampered bundle never triggers a vault
	// fetch, and before user code runs so a missing secret fails the
	// activation with CS_SECRET_NOT_FOUND rather than leaving the
	// function to crash on an undefined env var. See
	// docs/15-security.md "Secrets".
	envVars, secretErr := i.resolveSecrets(execCtx, req, versionMeta.Config.Secrets)
	if secretErr != nil {
		return api.InvocationResult{}, secretErr
	}
	execCtx = runtime.WithEnv(execCtx, envVars)
	// E6.02: load the tenant's egress allowlist and thread the compiled
	// matcher into runtime via context. Missing or malformed policies
	// fall through to the legacy "manifest http.allowHosts + private-IP
	// block" guardrails so existing tenants keep working until they
	// opt in. See docs/15-security.md "Network egress".
	if matcher := i.loadEgressMatcher(ctx, req.Tenant); matcher != nil {
		execCtx = runtime.WithEgressMatcher(execCtx, matcher)
	}
	out := i.safeExecute(execCtx, bundleBytes, req)
	// max_concurrency limits how many copies of the function run. The next one
	// need not wait until the outcome of this one is written.
	leaveVersion()
	// Surface size-limit enforcement at the invoker boundary. The runtime
	// has already truncated to limits.MaxResultBytes / MaxLogBytes; here we
	// stamp the documented sentinel header on the response so synchronous
	// callers (via cs-http-gateway) can detect truncation, and emit a
	// warning log line tagged with CS_RESULT_TOO_LARGE for observability.
	// See docs/26-capacity-and-limits.md.
	if out.Truncated {
		out.Result = annotateTruncatedResult(out.Result)
		if i.logger != nil {
			i.logger.Warn(ctx, "activation truncated tenant="+req.Tenant+
				" activation_id="+req.ActivationID+
				" code="+string(cserrors.CSResultTooLarge))
		}
	}
	// E7.02: ask the sampler what to do now that the runtime has returned.
	// Tail samplers may promote a skeleton to a full record (record the
	// result blob + logs) when the outcome matches an error/slow rule.
	finalDecision := decider.OnComplete(samplingMeta, observability.SamplingOutcome{
		Status:     out.Status,
		DurationMS: out.DurationMS,
	}, initialDecision)

	terminal := activation
	terminal.Status = out.Status
	terminal.EndMS = time.Now().UnixMilli()
	terminal.DurationMS = out.DurationMS
	terminal.SamplingDecision = finalDecision.Reason
	if finalDecision.PersistFull {
		terminal.Error = out.Error
		terminal.Result = out.Result
		terminal.ResultTruncated = out.Truncated
	}

	// Skipped activations did not write a running row, so there is no CAS
	// row to update. Skeleton-only completions still CAS so the row
	// transitions from running to its terminal status (with status +
	// duration only — no result blob).
	if recorded {
		updated, err := i.store.CompleteActivation(ctx, terminal, actTTL)
		if err != nil {
			return api.InvocationResult{}, err
		}
		if !updated {
			return api.InvocationResult{}, cserrors.New(cserrors.CSStorageCASFailed, "activation state changed concurrently")
		}
	}

	result := api.InvocationResult{
		ActivationID: req.ActivationID,
		RequestID:    req.RequestID,
		Status:       out.Status,
		DurationMS:   out.DurationMS,
		Result:       out.Result,
		Error:        out.Error,
	}
	output := persistence.InvocationOutput{Tenant: req.Tenant, Recorded: recorded, Result: result}
	if finalDecision.PersistLogs {
		output.Logs = out.Logs
		// The runtime cut the log at limits.MaxLogBytes. Readers (CLI,
		// dashboards) find a stable marker at its end.
		if out.Truncated && len(out.Logs) > 0 {
			output.Logs = append(output.Logs, "[warn] "+string(cserrors.CSLogLimitExceeded))
		}
	}
	// Whoever waits for this invocation reads the result from storage. If it
	// cannot be written, the next delivery finds the finished activation and
	// tries again.
	if err := i.store.SaveInvocationOutput(ctx, output, actTTL); err != nil {
		return result, err
	}
	// The activation is already terminal. If the answer cannot be delivered
	// the invocation goes back to the queue, and its next delivery answers
	// with the stored result instead of running the function again.
	if err := i.broker.PublishResult(ctx, req.Tenant, result); err != nil {
		return result, err
	}

	if req.Trigger.Type == "schedule" {
		if sched, ok := req.Trigger.Source["schedule_name"].(string); ok && sched != "" {
			_ = i.store.ClearScheduleInflight(ctx, req.Tenant, req.Namespace, sched)
		}
	}
	return result, nil
}

// answerFinished answers an invocation whose activation already reached its
// final state, with the stored result instead of another run.
func (i *invoker) answerFinished(ctx context.Context, req api.InvocationRequest, existing api.ActivationRecord) (api.InvocationResult, error) {
	stored := api.InvocationResult{
		ActivationID: existing.ActivationID,
		RequestID:    req.RequestID,
		Status:       existing.Status,
		DurationMS:   existing.DurationMS,
		Result:       existing.Result,
		Error:        existing.Error,
	}
	// Recorded is left out, because the logs are those of the run itself.
	if err := i.store.SaveInvocationOutput(ctx, persistence.InvocationOutput{Tenant: req.Tenant, Result: stored}, 0); err != nil {
		return stored, err
	}
	return stored, i.broker.PublishResult(ctx, req.Tenant, stored)
}

// annotateTruncatedResult returns a copy of the function response with the
// documented X-CS-Truncated sentinel header set so synchronous HTTP callers
// can detect that the runtime capped the payload at the configured limits.
// When result is nil the function is a no-op.
func annotateTruncatedResult(result *api.FunctionResponse) *api.FunctionResponse {
	if result == nil {
		return nil
	}
	out := *result
	if out.Headers == nil {
		out.Headers = make(map[string]string, 1)
	} else {
		copyHeaders := make(map[string]string, len(out.Headers)+1)
		for k, v := range out.Headers {
			copyHeaders[k] = v
		}
		out.Headers = copyHeaders
	}
	out.Headers["X-CS-Truncated"] = "response"
	return &out
}

// tenantInflightCapacity returns the per-tenant inflight cap. It is
// independent of the global worker pool capacity: a single tenant must not
// be able to exhaust the pool for everyone else. The CS_INVOKER_TENANT_INFLIGHT
// env var allows an operator override without a config-schema change; future
// PRs may surface a dedicated YAML key. See docs/26-capacity-and-limits.md.
func tenantInflightCapacity() int {
	if v := os.Getenv("CS_INVOKER_TENANT_INFLIGHT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return limits.DefaultTenantMaxInflight
}

// acquireTenantInflight reserves a per-tenant inflight slot using the right
// mode for the trigger. Sync triggers (http) fail fast with
// CS_TENANT_INFLIGHT_LIMIT; async/queued triggers wait until capacity is
// available. The caller is responsible for invoking the returned release on
// completion.
func (i *invoker) acquireTenantInflight(ctx context.Context, req api.InvocationRequest) (func(), error) {
	if isSyncTrigger(req.Trigger.Type) {
		release, err := i.tenantInflight.acquireSync(req.Tenant)
		if err != nil {
			if i.logger != nil {
				i.logger.Warn(ctx, "tenant inflight rejection tenant="+req.Tenant+" trigger="+req.Trigger.Type)
			}
			return nil, err
		}
		return release, nil
	}
	return i.tenantInflight.acquireAsync(ctx, req.Tenant)
}

// isSyncTrigger returns true when the trigger has a caller waiting on a
// response (HTTP). Schedule and cadence triggers are queued, so saturation is
// signalled by waiting rather than a 429.
func isSyncTrigger(triggerType string) bool {
	return triggerType == "http"
}

// sampler returns the Decider for the supplied trigger. It lazily
// constructs samplers per normalized policy so stateful samplers (head)
// keep their per-minute counters across invocations.
func (i *invoker) sampler(trigger api.Trigger) observability.Decider {
	if i.samplers == nil {
		i.samplers = newSamplerCache()
	}
	clock := i.clock
	if clock == nil {
		clock = time.Now
	}
	return i.samplers.deciderFor(trigger, clock)
}

func (i *invoker) versionSemaphore(req api.InvocationRequest, maxConcurrency int) chan struct{} {
	key := fmt.Sprintf("%s:%s:%s:%d", req.Tenant, req.Namespace, req.Ref.Function, req.Ref.Version)
	i.mu.Lock()
	defer i.mu.Unlock()
	if sem, ok := i.versionSems[key]; ok {
		return sem
	}
	sem := make(chan struct{}, max(1, maxConcurrency))
	i.versionSems[key] = sem
	return sem
}

type runtimeKV struct {
	store persistence.Provider
}

func (k runtimeKV) Get(ctx context.Context, tenant, key string) (string, error) {
	return k.store.KVGet(ctx, tenant, key)
}

func (k runtimeKV) Set(ctx context.Context, tenant, key, value string, ttlSeconds int) error {
	return k.store.KVSet(ctx, tenant, key, value, time.Duration(max(0, ttlSeconds))*time.Second)
}

func (k runtimeKV) Del(ctx context.Context, tenant, key string) error {
	return k.store.KVDel(ctx, tenant, key)
}

// runtimePublisher publishes messages on behalf of functions. The envelope
// tenant is always the invoking tenant, and the platform's own topics are
// refused even if an operator renamed them outside the reserved "cs."
// namespace.
type runtimePublisher struct {
	broker         messaging.Provider
	platformTopics map[string]struct{}
}

func newRuntimePublisher(broker messaging.Provider, cfg config.Config) runtimePublisher {
	topics := cfg.Plugins.Messaging.CodeQ.Topics
	reserved := map[string]struct{}{}
	for _, t := range []string{topics.Invoke, topics.DLQInvoke} {
		if t = strings.TrimSpace(t); t != "" {
			reserved[t] = struct{}{}
		}
	}
	return runtimePublisher{broker: broker, platformTopics: reserved}
}

func (p runtimePublisher) Publish(ctx context.Context, tenant, topic string, payload any) error {
	if strings.TrimSpace(tenant) == "" {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq publish requires a tenant")
	}
	if _, reserved := p.platformTopics[topic]; reserved || runtime.IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic is reserved for the platform")
	}
	return p.broker.Publish(ctx, topic, tenant, "RuntimePublish", payload)
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func atoi(v string, fallback int) int {
	parsed, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return parsed
}

// resolveTraceParent stamps ParentActivationID / RootActivationID on the
// activation record using the trigger's parent_activation_id hint (set by
// the gateway after reading X-CS-Parent-Activation). When no parent is set
// the activation is the root of its decision tree and inherits its own ID
// as RootActivationID. When the parent activation has already terminated we
// reuse its RootActivationID so siblings share a stable root pointer.
// Lookup failures are non-fatal: tracing is best-effort and must never
// block the invocation hot path.
func resolveTraceParent(ctx context.Context, store persistence.Provider, rec *api.ActivationRecord) {
	if rec == nil {
		return
	}
	parent := triggerParentActivationID(rec.Trigger)
	if parent == "" {
		// Root activation: every node in the call tree references this ID.
		rec.RootActivationID = rec.ActivationID
		return
	}
	rec.ParentActivationID = parent
	// Best-effort: ignore lookup errors. We default to "parent is its own
	// root" so the child still has a defined RootActivationID even if the
	// parent record has already expired.
	if parentRec, err := store.GetActivation(ctx, rec.Tenant, parent); err == nil {
		if parentRec.RootActivationID != "" {
			rec.RootActivationID = parentRec.RootActivationID
			return
		}
		rec.RootActivationID = parentRec.ActivationID
		return
	}
	rec.RootActivationID = parent
}

// triggerParentActivationID extracts the parent_activation_id hint that the
// gateway places in Trigger.Source when an inbound HTTP carries the
// X-CS-Parent-Activation header. Returns "" when no parent was advertised.
func triggerParentActivationID(t api.Trigger) string {
	if t.Source == nil {
		return ""
	}
	v, _ := t.Source["parent_activation_id"].(string)
	return strings.TrimSpace(v)
}

// resolveSecrets walks the VersionConfig.Secrets list, asks the configured
// secret provider to materialise each one, and returns the resulting
// {name -> value} map ready to be stamped onto the activation context via
// runtime.WithEnv.
func (i *invoker) resolveSecrets(ctx context.Context, req api.InvocationRequest, refs []string) (map[string]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if i.secretsProvider == nil {
		return nil, cserrors.New(cserrors.CSSecretUnavailable, "secrets provider not configured")
	}
	out := make(map[string]string, len(refs))
	for _, raw := range refs {
		ref, err := secrets.ParseRef(raw)
		if err != nil {
			return nil, cserrors.Wrap(cserrors.CSValidationFailed, "invalid secret reference", err)
		}
		value, err := i.secretsProvider.Get(ctx, req.Tenant, ref)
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

// denyAllEgress is applied when a tenant's egress policy exists but cannot
// be read or compiled. Failing closed keeps a transient store error from
// silently widening what a function can reach.
var denyAllEgress = mustCompileEgress(egress.Policy{DefaultDeny: true})

func mustCompileEgress(p egress.Policy) *egress.Matcher {
	m, err := egress.Compile(p)
	if err != nil {
		panic(err)
	}
	return m
}

// loadEgressMatcher fetches the tenant's egress allowlist (roadmap
// E6.02) and compiles it into a runtime/egress.Matcher. It returns nil
// only when the tenant has no policy; any other failure returns a
// deny-all matcher.
func (i *invoker) loadEgressMatcher(ctx context.Context, tenant string) *egress.Matcher {
	if i == nil || i.store == nil || strings.TrimSpace(tenant) == "" {
		return nil
	}
	apiPolicy, err := i.store.GetEgressPolicy(ctx, tenant)
	if err != nil {
		var csErr *cserrors.CSError
		if stderrors.As(err, &csErr) && csErr.Code == cserrors.CSValidationFailed {
			return nil
		}
		if i.logger != nil {
			i.logger.Warn(ctx, "egress policy unreadable, denying all egress tenant="+tenant+": "+err.Error())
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
		if i.logger != nil {
			i.logger.Warn(ctx, "egress policy invalid, denying all egress tenant="+tenant+": "+err.Error())
		}
		return denyAllEgress
	}
	return matcher
}

// safeExecute runs the function and converts a Go panic raised inside a
// runtime or host API into a failed activation. Without it one faulty
// invocation would take down the invoker and every tenant's work with it.
func (i *invoker) safeExecute(ctx context.Context, bundleBytes []byte, req api.InvocationRequest) (out runtime.ExecutionOutput) {
	defer func() {
		if rec := recover(); rec != nil {
			if i.logger != nil {
				i.logger.Warn(ctx, fmt.Sprintf("runtime panic activation=%s tenant=%s: %v", req.ActivationID, req.Tenant, rec))
			}
			out = runtime.ExecutionOutput{
				Status:       "error",
				Error:        &api.InvocationError{Type: "RuntimePanic", Message: "the runtime failed while executing the function"},
				ResolvedCode: cserrors.CSRuntimeException,
			}
		}
	}()
	return i.runner.Execute(ctx, bundleBytes, req)
}

// registerRuntimeAdapters installs the cs-wasm and cs-python runners with
// the invoker's providers and limits. The adapter packages register
// themselves at init() with an in-memory KV, a no-op publisher and default
// limits; left in place, that default would give every tenant the same
// in-process KV and ignore the operator's limits.
func registerRuntimeAdapters(kv runtime.KVProvider, codeq runtime.CodeQProvider, maxResultBytes, maxErrorBytes, maxLogBytes int) {
	runtime.DefaultRegistry.Register(wasm.NewRunner(kv, codeq, maxResultBytes, maxErrorBytes, maxLogBytes))
	runtime.DefaultRegistry.Register(python.NewRunner(kv, codeq, maxResultBytes, maxErrorBytes, maxLogBytes))
}
