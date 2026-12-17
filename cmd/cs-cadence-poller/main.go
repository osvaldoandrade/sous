package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/workflow"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/observability"
	_ "github.com/osvaldoandrade/sous/internal/plugins/drivers"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/registry"
)

type poller struct {
	cfg    config.Config
	store  persistence.Provider
	broker messaging.Provider
	client cadence.Client
	logger *observability.Logger

	mu          sync.Mutex
	running     map[string]context.CancelFunc
	bindingSems map[string]chan struct{}
	activation  map[string]taskInfo

	heartbeatLast map[string]time.Time

	// idemStore deduplicates Cadence activity-task deliveries by hashing the
	// task_token. When a poll returns a task whose token already has a
	// terminal record, we skip publishing a fresh invocation and reply to
	// Cadence with the cached completion instead.
	idemStore idempotency.Store
}

// cadenceIdemTTL is the TTL the poller uses for token-keyed dedup
// reservations. It dominates Cadence's activity heartbeat/retry windows so
// even long-running activities can survive a poller restart without losing
// their dedup state.
const cadenceIdemTTL = 24 * time.Hour

type taskInfo struct {
	Tenant     string
	Namespace  string
	TaskToken  string
	TaskHash   string
	BindingKey string
	Semaphore  chan struct{}
	// OutputCodec is the codec name (per binding) the poller uses to
	// encode the activity completion payload before calling
	// RespondActivityTaskCompleted. Empty means JSON for back-compat.
	OutputCodec string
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

	p := &poller{
		cfg:           cfg,
		store:         store,
		broker:        broker,
		client:        cadence.NewHTTPClient(cfg.CSCadencePoller.Cadence.Addr),
		logger:        observability.NewLogger("cs-cadence-poller"),
		running:       make(map[string]context.CancelFunc),
		bindingSems:   make(map[string]chan struct{}),
		activation:    make(map[string]taskInfo),
		heartbeatLast: make(map[string]time.Time),
		idemStore:     idempotency.NewMemoryStore(nil),
	}
	if err := p.run(); err != nil {
		panic(err)
	}
}

func (p *poller) run() error {
	go p.serveHTTP()
	ctx := context.Background()
	go p.refreshLoop(ctx)
	go p.consumeHeartbeats(ctx)
	select {}
}

func (p *poller) serveHTTP() {
	mux := http.NewServeMux()
	mux.Handle("/metrics", observability.MetricsHandler(prometheus.NewRegistry()))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		err := p.store.Ping(r.Context())
		if err == nil {
			err = p.broker.Ping(r.Context())
		}
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(err.Error()))
			return
		}
		_, _ = w.Write([]byte("ready"))
	})
	_ = http.ListenAndServe(":8084", mux)
}

func (p *poller) refreshLoop(ctx context.Context) {
	interval := time.Duration(max(1, p.cfg.CSCadencePoller.RefreshSeconds)) * time.Second
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := p.refreshBindings(ctx); err != nil {
			p.logger.Warn(ctx, "binding refresh failed: "+err.Error())
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *poller) refreshBindings(ctx context.Context) error {
	bindings, err := p.store.ListAllWorkerBindings(ctx)
	if err != nil {
		return err
	}
	desired := make(map[string]api.WorkerBinding)
	for _, b := range bindings {
		if !b.Enabled {
			continue
		}
		key := bindingKey(b)
		desired[key] = b
	}

	p.mu.Lock()
	for key, cancel := range p.running {
		if _, ok := desired[key]; !ok {
			cancel()
			delete(p.running, key)
			delete(p.bindingSems, key)
		}
	}
	for key, binding := range desired {
		if _, ok := p.running[key]; ok {
			continue
		}
		pollCtx, cancel := context.WithCancel(ctx)
		p.running[key] = cancel
		sem := make(chan struct{}, max(1, binding.Limits.MaxInflightTasks))
		p.bindingSems[key] = sem
		// E8.01: workflow-kind bindings get a dedicated decision-task
		// poller that runs the workflow executor inline. Activity-kind
		// bindings (the default, and any pre-E8.01 binding with an
		// empty Kind) keep the original ActivityTask poll path so the
		// dispatch is fully backwards compatible.
		if binding.Kind == api.CadenceBindingKindWorkflow {
			for n := 0; n < max(1, binding.Pollers.Activity); n++ {
				go p.pollDecisionLoop(pollCtx, binding, sem)
			}
			continue
		}
		for n := 0; n < max(1, binding.Pollers.Activity); n++ {
			go p.pollLoop(pollCtx, binding, sem)
		}
	}
	p.mu.Unlock()
	return nil
}

func (p *poller) pollLoop(ctx context.Context, binding api.WorkerBinding, sem chan struct{}) {
	key := bindingKey(binding)
	principal := api.Principal{Sub: "sp:cs-cadence-poller", Roles: []string{"role:cadence", "sp:cs-cadence-poller"}}
	for {
		select {
		case <-ctx.Done():
			return
		case sem <- struct{}{}:
		default:
			time.Sleep(100 * time.Millisecond)
			continue
		}

		task, err := p.client.PollActivityTask(ctx, binding.Domain, binding.Tasklist, binding.WorkerID)
		if err != nil {
			<-sem
			p.logger.Warn(ctx, "cadence poll failed: "+err.Error())
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if task == nil || task.TaskToken == "" {
			<-sem
			continue
		}
		ref, ok := binding.ActivityMap[task.ActivityType]
		if !ok {
			_ = p.client.RespondActivityFailed(ctx, task.TaskToken, "mapping_not_found", []byte("activity not mapped"))
			<-sem
			continue
		}
		version, err := p.store.ResolveVersion(ctx, binding.Tenant, binding.Namespace, ref.Function, ref.Alias, ref.Version)
		if err != nil {
			_ = p.client.RespondActivityFailed(ctx, task.TaskToken, "resolve_version_failed", []byte(err.Error()))
			<-sem
			continue
		}
		meta, _, err := p.store.GetVersion(ctx, binding.Tenant, binding.Namespace, ref.Function, version)
		if err != nil {
			_ = p.client.RespondActivityFailed(ctx, task.TaskToken, "version_not_found", []byte(err.Error()))
			<-sem
			continue
		}
		if !api.IntersectsRoles(meta.Config.Authz.InvokeCadenceRoles, principal) {
			_ = p.client.RespondActivityFailed(ctx, task.TaskToken, "role_missing", []byte("invoke_cadence_roles missing"))
			<-sem
			continue
		}

		taskHash := hashToken(task.TaskToken)
		// Derive a sticky activation_id from the task token so a retried
		// Cadence delivery reuses the same logical activation. We keep the
		// legacy uuid format by hashing the token into a UUIDv5 namespace.
		activationID := uuid.NewSHA1(uuid.NameSpaceOID, []byte("cadence:"+binding.Tenant+":"+taskHash)).String()
		// Consult the dedup store before publishing — if a prior delivery
		// of the same token already produced a terminal result, replay it
		// to Cadence rather than re-running the function.
		reserved, idemErr := p.idemStore.Reserve(ctx, taskHash, activationID, taskHash, cadenceIdemTTL)
		if idemErr == nil && !reserved.Created && reserved.Record.Terminal {
			p.replayCadenceResult(ctx, task.TaskToken, reserved.Record)
			_ = p.store.DeleteCadenceTaskMapping(ctx, binding.Tenant, binding.Namespace, taskHash)
			<-sem
			continue
		}
		invocation := api.InvocationRequest{
			ActivationID: activationID,
			RequestID:    "req_" + uuid.NewString(),
			Tenant:       binding.Tenant,
			Namespace:    binding.Namespace,
			Ref:          api.FunctionRef{Function: ref.Function, Alias: ref.Alias, Version: version},
			Trigger: api.Trigger{Type: "cadence", Source: map[string]any{
				"domain":       task.Domain,
				"tasklist":     task.Tasklist,
				"workflowId":   task.WorkflowID,
				"runId":        task.RunID,
				"activityId":   task.ActivityID,
				"activityType": task.ActivityType,
				"attempt":      task.Attempt,
			}},
			Principal:  principal,
			DeadlineMS: time.Now().Add(time.Duration(meta.Config.TimeoutMS) * time.Millisecond).UnixMilli(),
			Event: map[string]any{
				"type": "cadence.activity",
				"cadence": map[string]any{
					"domain":       task.Domain,
					"tasklist":     task.Tasklist,
					"workflowId":   task.WorkflowID,
					"runId":        task.RunID,
					"activityId":   task.ActivityID,
					"activityType": task.ActivityType,
					"attempt":      task.Attempt,
				},
				"input": buildEventInput(task.InputBase64, binding.InputCodec),
			},
		}
		if err := p.broker.PublishInvocation(ctx, invocation); err != nil {
			_ = p.client.RespondActivityFailed(ctx, task.TaskToken, "publish_failed", []byte(err.Error()))
			<-sem
			continue
		}

		_ = p.store.PutCadenceTaskMapping(ctx, binding.Tenant, binding.Namespace, taskHash, activationID, 24*time.Hour)
		p.mu.Lock()
		p.activation[activationID] = taskInfo{
			Tenant:      binding.Tenant,
			Namespace:   binding.Namespace,
			TaskToken:   task.TaskToken,
			TaskHash:    taskHash,
			BindingKey:  key,
			Semaphore:   sem,
			OutputCodec: binding.OutputCodec,
		}
		p.mu.Unlock()
		go p.awaitResult(ctx, invocation)
	}
}

// pollDecisionLoop is the workflow-side counterpart to pollLoop. It
// long-polls Cadence for DecisionTasks on a workflow-kind binding,
// resolves the workflow function from binding.ActivityMap (keyed by
// WorkflowType for symmetry with the activity surface), runs the
// workflow executor inline against the delivered history, and ships
// the resulting decisions back via RespondDecisionTaskCompleted.
//
// E8.01 MVP scope: one decision at a time, no pagination of the
// embedded history, no parent-workflow/signal routing. The executor
// itself (internal/cadence/workflow) is the seam where deferred
// features (Timer, Signal, ContinueAsNew, ...) plug in later. See
// docs/12-cadence-integration.md "Workflows (E8.01)".
func (p *poller) pollDecisionLoop(ctx context.Context, binding api.WorkerBinding, sem chan struct{}) {
	principal := api.Principal{Sub: "sp:cs-cadence-poller", Roles: []string{"role:cadence", "sp:cs-cadence-poller"}}
	exec := &workflow.Executor{}
	for {
		select {
		case <-ctx.Done():
			return
		case sem <- struct{}{}:
		default:
			time.Sleep(100 * time.Millisecond)
			continue
		}

		task, err := p.client.PollDecisionTask(ctx, binding.Domain, binding.Tasklist, binding.WorkerID)
		if err != nil {
			<-sem
			p.logger.Warn(ctx, "cadence decision poll failed: "+err.Error())
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if task == nil || len(task.TaskToken) == 0 {
			<-sem
			continue
		}

		decisions := p.runWorkflowDecision(ctx, binding, principal, exec, task)
		if respErr := p.client.RespondDecisionTaskCompleted(ctx, task.TaskToken, decisions); respErr != nil {
			p.logger.Warn(ctx, "respond decision completed failed: "+respErr.Error())
		}
		<-sem
	}
}

// runWorkflowDecision resolves the workflow function, executes it
// against the task's history, and returns the decisions to ship back
// to Cadence. Any precondition failure (missing mapping, missing
// version, role mismatch, malformed bundle) is logged and returns
// nil decisions — the caller still acks the task so Cadence stops
// re-delivering it. A future revision will distinguish "ack with
// fail" vs "ack with complete" via RespondDecisionTaskFailed.
func (p *poller) runWorkflowDecision(
	ctx context.Context,
	binding api.WorkerBinding,
	principal api.Principal,
	exec *workflow.Executor,
	task *cadence.DecisionTask,
) []cadence.Decision {
	ref, ok := binding.ActivityMap[task.WorkflowType]
	if !ok {
		p.logger.Warn(ctx, "workflow_type not mapped: "+task.WorkflowType)
		return nil
	}
	version, err := p.store.ResolveVersion(ctx, binding.Tenant, binding.Namespace, ref.Function, ref.Alias, ref.Version)
	if err != nil {
		p.logger.Warn(ctx, "workflow resolve_version_failed: "+err.Error())
		return nil
	}
	meta, bundleBytes, err := p.store.GetVersion(ctx, binding.Tenant, binding.Namespace, ref.Function, version)
	if err != nil {
		p.logger.Warn(ctx, "workflow version_not_found: "+err.Error())
		return nil
	}
	if !api.IntersectsRoles(meta.Config.Authz.InvokeCadenceRoles, principal) {
		p.logger.Warn(ctx, "workflow role_missing")
		return nil
	}
	files, err := bundle.ExtractTar(bundleBytes)
	if err != nil {
		p.logger.Warn(ctx, "workflow bundle extract failed: "+err.Error())
		return nil
	}
	source, ok := files["function.js"]
	if !ok {
		p.logger.Warn(ctx, "workflow bundle missing function.js")
		return nil
	}
	res, err := exec.Execute(ctx, source, task)
	if err != nil {
		p.logger.Warn(ctx, "workflow executor error: "+err.Error())
		return nil
	}
	return res.Decisions
}

// resultGrace is how long past the invocation's deadline the poller still
// waits for its answer.
const resultGrace = 5 * time.Second

// awaitResult waits for the answer of one published invocation and reports it
// to Cadence. It always releases the activity's slot: an invocation that is
// never answered is failed as a timeout, which Cadence retries by policy.
func (p *poller) awaitResult(ctx context.Context, inv api.InvocationRequest) {
	// The activity was accepted, so removing its binding does not abandon it.
	ctx = context.WithoutCancel(ctx)
	waitCtx, cancel := context.WithDeadline(ctx, time.UnixMilli(inv.DeadlineMS).Add(resultGrace))
	defer cancel()
	res, err := p.broker.WaitForResult(waitCtx, inv.RequestID)
	if err != nil {
		p.logger.Warn(ctx, "no result for activation "+inv.ActivationID+": "+err.Error())
		res = api.InvocationResult{Status: "timeout", Error: &api.InvocationError{Type: "Timeout", Message: "the function did not answer before its deadline"}}
	}
	res.ActivationID = inv.ActivationID
	if err := p.completeActivity(ctx, res); err != nil {
		p.logger.Warn(ctx, "cadence did not accept the result of activation "+inv.ActivationID+": "+err.Error())
	}
}

// completeActivity reports a result to Cadence and forgets the activity.
func (p *poller) completeActivity(ctx context.Context, res api.InvocationResult) error {
	p.mu.Lock()
	info, ok := p.activation[res.ActivationID]
	if ok {
		delete(p.activation, res.ActivationID)
		delete(p.heartbeatLast, res.ActivationID)
	}
	p.mu.Unlock()
	if !ok {
		return nil
	}
	defer func() {
		select {
		case <-info.Semaphore:
		default:
		}
	}()

	// Persist the terminal result so a subsequent Cadence redelivery
	// of the same task_token short-circuits to the cached completion
	// (see pollLoop dedup check).
	cached, _ := json.Marshal(cadenceCachedResult{Status: res.Status, Result: res.Result, Err: res.Error})
	errMsg := ""
	if res.Error != nil {
		errMsg = res.Error.Message
	}
	_ = p.idemStore.Commit(ctx, info.TaskHash, info.TaskHash, cached, errMsg)

	if res.Status == "success" {
		payload, encErr := encodeActivityPayload(info.OutputCodec, res.Result)
		if encErr != nil {
			p.logger.Warn(ctx, "codec encode failed: "+encErr.Error())
			if err := p.client.RespondActivityFailed(ctx, info.TaskToken, "codec_encode_failed", []byte(encErr.Error())); err != nil {
				return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond failed", err)
			}
			_ = p.store.DeleteCadenceTaskMapping(ctx, info.Tenant, info.Namespace, info.TaskHash)
			return nil
		}
		encoded := []byte(base64.StdEncoding.EncodeToString(payload))
		if err := p.client.RespondActivityCompleted(ctx, info.TaskToken, encoded); err != nil {
			return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond completed", err)
		}
	} else {
		reason := "error"
		if res.Status == "timeout" {
			reason = "timeout"
		}
		// Error details stay JSON regardless of the binding's output
		// codec: workflow consumers expect a stable structured error
		// envelope, not a binary payload they may not be able to parse.
		details, _ := json.Marshal(res.Error)
		encoded := []byte(base64.StdEncoding.EncodeToString(details))
		if err := p.client.RespondActivityFailed(ctx, info.TaskToken, reason, encoded); err != nil {
			return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond failed", err)
		}
	}
	_ = p.store.DeleteCadenceTaskMapping(ctx, info.Tenant, info.Namespace, info.TaskHash)
	return nil
}

// cadenceCachedResult is the payload stored in the dedup store after a
// Cadence activity completes. A retried delivery reads this back and
// responds to Cadence with the prior result instead of re-running the
// function — see pollLoop.
type cadenceCachedResult struct {
	Status string                `json:"status"`
	Result *api.FunctionResponse `json:"result,omitempty"`
	Err    *api.InvocationError  `json:"error,omitempty"`
}

// encodeActivityPayload encodes a FunctionResponse using the codec named
// by the binding. The RawBytesCodec branch needs special handling: it
// expects raw bytes, not a FunctionResponse — so when the binding selected
// raw the poller treats res.Body as the wire payload, base64-decoding it
// if the function marked it as such. Empty codec names resolve to
// JSONCodec via LookupCodec, preserving the pre-E8.02 behaviour.
func encodeActivityPayload(codecName string, res *api.FunctionResponse) ([]byte, error) {
	c := cadence.LookupCodec(codecName)
	if _, isRaw := c.(cadence.RawBytesCodec); isRaw {
		if res == nil {
			return nil, nil
		}
		if res.IsBase64Encoded {
			return base64.StdEncoding.DecodeString(res.Body)
		}
		return []byte(res.Body), nil
	}
	return c.Encode(res)
}

// buildEventInput shapes the per-binding `event.input` payload published
// to cs-invoker-pool. For the default JSON path the input keeps the
// historical `{"raw_base64": "..."}` envelope so cs-js consumers stay on
// their existing string contract. For binary codecs the same envelope
// shape is used (still base64 — the wire was always base64), but a
// `codec` hint is attached so the runtime can route the decoder
// correctly. Unknown codec names defensively fall back to "json" so a
// binding that slipped past validation still produces a parseable event.
func buildEventInput(inputBase64, codecName string) map[string]any {
	resolved := codecName
	if resolved == "" || !cadence.IsCodecRegistered(resolved) {
		resolved = "json"
	}
	return map[string]any{
		"raw_base64":   inputBase64,
		"codec":        resolved,
		"content_type": cadence.LookupCodec(resolved).ContentType(),
	}
}

// replayCadenceResult sends a cached completion back to Cadence using the
// supplied task token. It mirrors the logic in completeActivity but pulls the
// status/result/error from the idempotency record persisted on the original
// activation's success.
func (p *poller) replayCadenceResult(ctx context.Context, taskToken string, rec idempotency.Record) {
	var cached cadenceCachedResult
	if err := json.Unmarshal(rec.Result, &cached); err != nil {
		// If the cached payload is corrupt, fail closed: tell Cadence the
		// activity failed so the workflow can decide whether to retry.
		_ = p.client.RespondActivityFailed(ctx, taskToken, "dedup_cache_corrupt", []byte(err.Error()))
		return
	}
	if cached.Status == "success" {
		payload, _ := json.Marshal(cached.Result)
		encoded := []byte(base64.StdEncoding.EncodeToString(payload))
		_ = p.client.RespondActivityCompleted(ctx, taskToken, encoded)
		return
	}
	reason := "error"
	if cached.Status == "timeout" {
		reason = "timeout"
	}
	details, _ := json.Marshal(cached.Err)
	encoded := []byte(base64.StdEncoding.EncodeToString(details))
	_ = p.client.RespondActivityFailed(ctx, taskToken, reason, encoded)
}

func (p *poller) consumeHeartbeats(ctx context.Context) {
	_ = p.broker.ConsumePlatform(ctx, "cs.cadence.heartbeat", func(env messaging.Envelope) error {
		var body struct {
			ActivationID  string `json:"activation_id"`
			DetailsBase64 string `json:"details_base64"`
		}
		if err := json.Unmarshal(env.Body, &body); err != nil {
			return nil
		}
		p.mu.Lock()
		info, ok := p.activation[body.ActivationID]
		if !ok {
			p.mu.Unlock()
			return nil
		}
		last := p.heartbeatLast[body.ActivationID]
		if !last.IsZero() {
			minGap := time.Second / time.Duration(max(1, p.cfg.CSCadencePoller.Heartbeat.MaxPerSecond))
			if time.Since(last) < minGap {
				p.mu.Unlock()
				return nil
			}
		}
		p.heartbeatLast[body.ActivationID] = time.Now()
		p.mu.Unlock()

		details, _ := base64.StdEncoding.DecodeString(body.DetailsBase64)
		if err := p.client.RecordActivityHeartbeat(ctx, info.TaskToken, details); err != nil {
			return cserrors.Wrap(cserrors.CSCadenceHBFailed, "failed to record cadence heartbeat", err)
		}
		return nil
	})
}

func bindingKey(b api.WorkerBinding) string {
	return b.Tenant + ":" + b.Namespace + ":" + b.Name
}

func hashToken(token string) string {
	s := sha256.Sum256([]byte(token))
	return hex.EncodeToString(s[:])
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func min(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

type atomicInt64 struct {
	v int64
}

func (a *atomicInt64) Add(delta int64) int64 {
	return atomic.AddInt64(&a.v, delta)
}

func (a *atomicInt64) Load() int64 {
	return atomic.LoadInt64(&a.v)
}
