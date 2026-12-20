package runtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

var (
	exportDefaultNamedRegex = regexp.MustCompile(`export\s+default\s+(async\s+)?function\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(`)
	exportDefaultAnonRegex  = regexp.MustCompile(`export\s+default\s+(async\s+)?function\s*\(`)
)

type Runner struct {
	kv                  KVProvider
	codeq               CodeQProvider
	httpClient          *http.Client
	maxResultBytes      int
	maxErrorBytes       int
	maxLogBytes         int
	allowPrivateIPCheck bool
}

type ExecutionOutput struct {
	Status       string
	Result       *domain.FunctionResponse
	Error        *domain.InvocationError
	Logs         []string
	Truncated    bool
	DurationMS   int64
	ResolvedCode cserrors.Code
	// Runtime names the runtime that ran the function, once the manifest
	// was read.
	Runtime string
}

func NewRunner(kv KVProvider, codeq CodeQProvider, maxResultBytes, maxErrorBytes, maxLogBytes int) *Runner {
	if kv == nil {
		kv = NewMemoryKV()
	}
	if codeq == nil {
		codeq = NopCodeQ{}
	}
	if maxResultBytes <= 0 {
		maxResultBytes = 256 * 1024
	}
	if maxErrorBytes <= 0 {
		maxErrorBytes = 64 * 1024
	}
	if maxLogBytes <= 0 {
		maxLogBytes = 1 * 1024 * 1024
	}
	r := &Runner{
		kv:                  kv,
		codeq:               codeq,
		maxResultBytes:      maxResultBytes,
		maxErrorBytes:       maxErrorBytes,
		maxLogBytes:         maxLogBytes,
		allowPrivateIPCheck: true,
	}
	r.httpClient = egress.NewHTTPClient(func() bool { return r.allowPrivateIPCheck })
	return r
}

// egressCtxKey is the context key the runner uses to thread a
// per-activation egress.Matcher into bindHTTP without changing the
// Execute signature. cs-invoker-pool tags the context after loading
// the tenant policy; bindHTTP reads it during binding setup.
type egressCtxKey struct{}

// WithEgressMatcher returns ctx tagged with m. Passing a nil matcher
// is a no-op so callers can safely defer to the legacy
// "manifest http.allowHosts + private-IP block" guardrails when no
// policy is loaded.
func WithEgressMatcher(ctx context.Context, m *egress.Matcher) context.Context {
	if m == nil {
		return ctx
	}
	return context.WithValue(ctx, egressCtxKey{}, m)
}

func egressMatcherFromContext(ctx context.Context) *egress.Matcher {
	m, _ := ctx.Value(egressCtxKey{}).(*egress.Matcher)
	return m
}

// EgressMatcherFromContext returns the tenant egress matcher stamped by
// WithEgressMatcher, or nil. Runtime adapters outside this package use it
// to apply the same tenant policy as cs-js.
func EgressMatcherFromContext(ctx context.Context) *egress.Matcher {
	return egressMatcherFromContext(ctx)
}

// SetAllowPrivateIPCheck toggles the runner-level private-IP guard.
// Tests that target a loopback HTTP server (httptest.NewServer binds
// 127.0.0.1) need to disable the guard so the call reaches the
// test server. Production code must leave it enabled — the private-IP
// block is a non-negotiable invariant from wiki/Operators-Security.md.
func (r *Runner) SetAllowPrivateIPCheck(enabled bool) {
	r.allowPrivateIPCheck = enabled
}

// jsFailure names the failures goja reports by their type: a stack overflow
// is a limit of the function, and an interrupt carries the Error it was given
// (ErrDeadlineExceeded or ErrCanceled), which nothing a function throws can
// pass for. A cancellation is reported without the line it stopped at.
func jsFailure(err error) error {
	var overflow *goja.StackOverflowError
	switch {
	case errors.As(err, &overflow):
		return &Error{Code: cserrors.CSRuntimeException, Type: ErrorTypeStackOverflow, Err: fmt.Errorf("the function nested more than %d calls", MaxCallStackSize)}
	case errors.Is(err, ErrCanceled):
		return ErrCanceled
	}
	return err
}

func (r *Runner) Execute(ctx context.Context, bundleBytes []byte, request domain.InvocationRequest) (out ExecutionOutput) {
	start := time.Now()
	out = ExecutionOutput{Status: "error"}

	files, err := bundle.ExtractTar(bundleBytes)
	if err != nil {
		out.Error = &domain.InvocationError{Type: "BundleError", Message: err.Error()}
		out.ResolvedCode = cserrors.CSValidationManifest
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}
	manifest, err := domain.ParseManifest(files["manifest.json"])
	if err != nil {
		out.Error = &domain.InvocationError{Type: "ManifestError", Message: err.Error()}
		out.ResolvedCode = cserrors.CSValidationManifest
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}
	// Whichever runtime runs the function, the outcome says which it was.
	defer func() { out.Runtime = domain.NormalizeRuntime(manifest.Runtime) }()
	// Dispatch on manifest.runtime. The cs-js fast path falls through
	// unchanged: every byte that follows in this function is the v0.1
	// behaviour, only reached when the manifest targets cs-js (the
	// implicit default for an empty runtime field). Non-cs-js runtimes
	// resolve to a registered Executor in DefaultRegistry — wasm and
	// python install themselves via init() functions, so importing
	// those packages is enough to wire them in. When the adapter
	// package is not imported (typical of unit-test binaries that
	// only exercise the JS path), selectRunner returns nil and we
	// return an explicit CS_RUNTIME_UNSUPPORTED so the caller does
	// not silently run the wrong runtime.
	if adapter := selectRunner(manifest.Runtime); adapter != nil {
		return adapter.Execute(ctx, bundleBytes, request)
	}
	if !isCSJS(manifest.Runtime) {
		out.Error = &domain.InvocationError{
			Type:    "RuntimeUnsupported",
			Message: "runtime not installed in this binary: " + manifest.Runtime,
		}
		out.ResolvedCode = cserrors.CSRuntimeUnsupported
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}
	// E5.01: load the frozen import map (if any) so the runtime can
	// satisfy bare specifiers locally. LoadImportMap returns an empty
	// map when import-map.json is absent — the v0.1 single-file path.
	importMap, err := bundle.LoadImportMap(files)
	if err != nil {
		out.Error = &domain.InvocationError{Type: "ImportMapError", Message: err.Error()}
		out.ResolvedCode = cserrors.CSValidationManifest
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}

	deadline := time.UnixMilli(request.DeadlineMS)
	if deadline.IsZero() || deadline.Before(time.Now()) {
		deadline = time.Now().Add(time.Duration(manifest.Limits.TimeoutMS) * time.Millisecond)
	}
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	// Secrets are taken out of what the function logs or fails with before
	// either is cut to its limit: a cut could leave part of a secret behind,
	// which nothing would recognize afterwards.
	secrets := EnvFromContext(ctx)
	collector := &logCollector{maxBytes: r.maxLogBytes, sink: LogSink(ctx), secrets: secrets}

	// From here on the memory the process takes is the function's.
	memoryMB := MemoryLimitMB(ctx, manifest)
	ArmMemoryGuard(ctx, int64(memoryMB)<<20)

	res, execErr := r.runJS(runCtx, files["function.js"], manifest, request, collector, importMap, files)
	out.Logs = collector.Logs()
	out.Truncated = collector.Truncated()
	if execErr != nil {
		// What goja reports is classified by its type and by what the host
		// functions threw, never by its text: see Classify.
		failure := Classify(runCtx, jsFailure(execErr))
		msg := Redact(failure.Error(), secrets)
		if len(msg) > r.maxErrorBytes {
			msg = msg[:r.maxErrorBytes]
			out.Truncated = true
		}
		out.Status = failure.Status()
		out.Error = &domain.InvocationError{Type: failure.Type, Message: msg}
		out.ResolvedCode = failure.Code
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}

	if err := domain.ValidateResultShape(res); err != nil {
		out.Status = "error"
		out.Error = &domain.InvocationError{Type: "ValidationError", Message: err.Error()}
		out.ResolvedCode = cserrors.CSRuntimeException
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}
	res, cut := CapResult(res, r.maxResultBytes)
	out.Truncated = out.Truncated || cut
	out.Status = "success"
	out.Result = res
	out.ResolvedCode = ""
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

// TriggerSource is what a function sees, as ctx.trigger.source, of where its
// invocation came from. Every runtime passes it.
func TriggerSource(trigger domain.Trigger) map[string]any {
	source := make(map[string]any, len(trigger.Source))
	for k, v := range trigger.Source {
		// The retry policy is the platform's business.
		if k != "retry_policy" {
			source[k] = v
		}
	}
	return source
}

// runJS executes the publisher's function.js in a fresh goja isolate,
// interrupted at the deadline or when the caller goes away.
//
// Nothing the function does ends the process or outlives the call: what
// its code throws where goja does not catch it, such as a getter of the
// result, fails the function; the error is read while the interrupt still
// holds (see settle); a panic of a host function or of the engine fails the
// invocation with ErrRuntimePanic; and an interrupt that reached Go code
// unwrapped is returned as the error it is.
func (r *Runner) runJS(ctx context.Context, code []byte, manifest domain.Manifest, request domain.InvocationRequest, logs *logCollector, importMap bundle.FrozenImportMap, files map[string][]byte) (res *domain.FunctionResponse, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			if interrupted, ok := rec.(*goja.InterruptedError); ok {
				res, err = nil, interrupted
				return
			}
			res, err = nil, RuntimePanic(ctx, rec)
		}
	}()
	rt := goja.New()
	// A function that recurses without end stops here, with an error of its
	// own, instead of growing the stack of the process until it dies.
	rt.SetMaxCallStackSize(MaxCallStackSize)

	timeout := time.Until(time.UnixMilli(request.DeadlineMS))
	if timeout <= 0 {
		timeout = time.Duration(manifest.Limits.TimeoutMS) * time.Millisecond
	}
	timer := time.AfterFunc(timeout, func() {
		rt.Interrupt(ErrDeadlineExceeded)
	})
	defer timer.Stop()
	// Whoever waited for this invocation went away: the function stops too.
	stopOnCancel := context.AfterFunc(ctx, func() {
		if errors.Is(context.Cause(ctx), context.Canceled) {
			rt.Interrupt(ErrCanceled)
		}
	})
	defer stopOnCancel()
	defer rt.ClearInterrupt()

	if thrown := rt.Try(func() { res, err = r.callHandler(ctx, rt, manifest, request, logs, code, importMap, files) }); thrown != nil {
		res, err = nil, thrown
	}
	if err != nil {
		return nil, settle(rt, err)
	}
	return res, nil
}

// callHandler sets up the cs.* surface and the imports of the bundle in rt,
// runs function.js and calls its default handler. importMap and files come
// from the bundle and let bare-specifier imports resolve against the frozen
// deps/ subtree; both are zero values for bundles without imports, in which
// case the runtime behaves exactly like the v0.1 single-file path.
func (r *Runner) callHandler(ctx context.Context, rt *goja.Runtime, manifest domain.Manifest, request domain.InvocationRequest, logs *logCollector, code []byte, importMap bundle.FrozenImportMap, files map[string][]byte) (*domain.FunctionResponse, error) {
	csObj := rt.NewObject()
	if err := r.bindLog(rt, csObj, logs); err != nil {
		return nil, err
	}
	if err := r.bindKV(ctx, rt, csObj, manifest.Capabilities.KV, ScopeKV(r.kv, request.Tenant)); err != nil {
		return nil, err
	}
	if err := r.bindCodeQ(ctx, rt, csObj, manifest.Capabilities.CodeQ, request.Tenant); err != nil {
		return nil, err
	}
	if err := r.bindHTTP(ctx, rt, csObj, manifest.Capabilities.HTTP); err != nil {
		return nil, err
	}
	if err := r.bindCadence(rt, csObj, request); err != nil {
		return nil, err
	}
	if err := r.bindEnv(ctx, rt, csObj); err != nil {
		return nil, err
	}
	if err := rt.Set("cs", csObj); err != nil {
		return nil, err
	}
	if err := rt.Set("exports", map[string]any{}); err != nil {
		return nil, err
	}
	// E5.01: wire the frozen import map so `import` statements in the
	// publisher's function.js resolve against the bundle's deps/ subtree
	// instead of failing to parse. bindImports is a no-op when the map
	// is empty so v0.1 single-file bundles keep their fast path.
	if err := bindImports(rt, importMap, files); err != nil {
		return nil, err
	}

	compiled := transformESModule(rewriteImportStatements(string(code)))
	if _, err := rt.RunString(compiled); err != nil {
		return nil, err
	}

	h := rt.Get("__cs_default")
	if goja.IsUndefined(h) || goja.IsNull(h) {
		exportsObj := rt.Get("exports")
		if obj := exportsObj.ToObject(rt); obj != nil {
			h = obj.Get("default")
		}
	}
	handler, ok := goja.AssertFunction(h)
	if !ok {
		return nil, fmt.Errorf("default handler not found")
	}

	ctxObj := map[string]any{
		"activation_id": request.ActivationID,
		"deadline_ms":   request.DeadlineMS,
		"tenant":        request.Tenant,
		"namespace":     request.Namespace,
		"function":      request.Ref.Function,
		"ref": map[string]any{
			"alias":   request.Ref.Alias,
			"version": request.Ref.Version,
		},
		// What started the invocation: for example the schedule and tick, the
		// topic of a subscription, and "attempt" for work that is retried.
		"trigger": map[string]any{"type": request.Trigger.Type, "source": TriggerSource(request.Trigger)},
		"principal": map[string]any{
			"sub":   request.Principal.Sub,
			"roles": request.Principal.Roles,
		},
	}

	val, err := handler(goja.Undefined(), rt.ToValue(request.Event), rt.ToValue(ctxObj))
	if err != nil {
		return nil, err
	}

	resolved, err := r.awaitValue(ctx, rt, val)
	if err != nil {
		return nil, err
	}

	if goja.IsUndefined(resolved) || goja.IsNull(resolved) {
		return &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{}, Body: ""}, nil
	}

	if obj := resolved.ToObject(rt); obj != nil && obj.ClassName() == "Object" {
		exported := resolved.Export()
		raw, err := json.Marshal(exported)
		if err != nil {
			return nil, err
		}
		var res domain.FunctionResponse
		if err := json.Unmarshal(raw, &res); err != nil {
			return nil, err
		}
		if res.StatusCode == 0 {
			res.StatusCode = 200
		}
		if res.Headers == nil {
			res.Headers = map[string]string{}
		}
		return &res, nil
	}

	body := JSONString(resolved.Export())
	return &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{}, Body: body}, nil
}

func (r *Runner) awaitValue(ctx context.Context, rt *goja.Runtime, val goja.Value) (goja.Value, error) {
	prom, ok := val.Export().(*goja.Promise)
	if !ok {
		return val, nil
	}
	if prom.State() == goja.PromiseStatePending {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
			return nil, fmt.Errorf("pending promise is not supported")
		}
	}
	if prom.State() == goja.PromiseStateRejected {
		// Export() for JS Error objects tends to lose the meaningful message (often ends up as an empty map),
		// so prefer extracting stack/message/name or falling back to JS stringification.
		reason := prom.Result()
		return nil, &jsError{message: formatPromiseRejection(rt, reason), cause: hostError(reason)}
	}
	return prom.Result(), nil
}

// jsError is what the function threw, or rejected with, read into Go: its
// text, and the error of a host function it let through, so that it is
// classified as it would be had the function not caught it, or not been
// async. Reading it calls nothing in the runtime.
type jsError struct {
	message string
	cause   error
}

func (e *jsError) Error() string { return e.message }

func (e *jsError) Unwrap() error { return e.cause }

// unreadableThrow is the text of a thrown value whose own code throws when
// it is read.
const unreadableThrow = "the function threw a value that cannot be read"

// settle reads an error goja returned while the function's interrupt still
// holds. The text of a thrown value comes from the value itself, by its
// toString or a getter, which may throw, or run until the deadline; read
// later, outside the runtime, it could end the process or never return.
// What settle returns calls nothing in the runtime.
func settle(rt *goja.Runtime, err error) error {
	var thrown *goja.Exception
	if !errors.As(err, &thrown) {
		return err
	}
	read := &jsError{message: unreadableThrow}
	// A value whose reading throws keeps what was read before.
	_ = rt.Try(func() { read.message = err.Error() })
	_ = rt.Try(func() { read.cause = errors.Unwrap(thrown) })
	return read
}

// hostError is the Go error a host function threw, when reason is the error
// object goja made of it (a GoError), or nil. Only a host function can put a
// Go error in a JS value.
func hostError(reason goja.Value) error {
	obj, ok := reason.(*goja.Object)
	if !ok {
		return nil
	}
	value := obj.Get("value")
	if value == nil {
		return nil
	}
	err, _ := value.Export().(error)
	return err
}

func formatPromiseRejection(rt *goja.Runtime, reason goja.Value) string {
	isNilish := func(v goja.Value) bool {
		return v == nil || goja.IsUndefined(v) || goja.IsNull(v)
	}

	if isNilish(reason) {
		return "promise rejected"
	}

	// Error-like objects: prefer stack, then name/message.
	if obj := reason.ToObject(rt); obj != nil {
		stack := obj.Get("stack")
		if !isNilish(stack) {
			if s := strings.TrimSpace(stack.String()); s != "" && s != "[object Object]" && s != "undefined" {
				return s
			}
		}

		msg := obj.Get("message")
		if !isNilish(msg) {
			m := strings.TrimSpace(msg.String())
			if m != "" && m != "[object Object]" && m != "undefined" {
				name := obj.Get("name")
				if !isNilish(name) {
					n := strings.TrimSpace(name.String())
					if n != "" && n != "[object Object]" && n != "undefined" {
						return fmt.Sprintf("%s: %s", n, m)
					}
				}
				return m
			}
		}
	}

	// JS stringification is usually meaningful for errors ("Error: boom").
	if s := strings.TrimSpace(reason.String()); s != "" && s != "[object Object]" && s != "undefined" {
		return s
	}

	// Last resort: JSON encoding of the exported value.
	exported := reason.Export()
	if exported == nil {
		return "promise rejected"
	}
	if raw, err := json.Marshal(exported); err == nil && len(raw) > 0 {
		return string(raw)
	}
	return fmt.Sprintf("%v", exported)
}

func (r *Runner) bindLog(rt *goja.Runtime, csObj *goja.Object, logs *logCollector) error {
	logObj := rt.NewObject()
	for _, level := range []string{"info", "warn", "error"} {
		lvl := level
		if err := logObj.Set(level, func(call goja.FunctionCall) goja.Value {
			var v any
			if len(call.Arguments) > 0 {
				v = call.Argument(0).Export()
			}
			logs.Append(lvl, v)
			return goja.Undefined()
		}); err != nil {
			return err
		}
	}
	return csObj.Set("log", logObj)
}

// bindKV exposes cs.kv. kv is already confined to the invoking tenant (see
// ScopeKV); the manifest prefixes only narrow access inside that tenant.
func (r *Runner) bindKV(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, caps domain.ManifestKVCaps, kv TenantKV) error {
	ops := map[string]struct{}{}
	for _, op := range caps.Ops {
		ops[op] = struct{}{}
	}
	allowedPrefixes := append([]string(nil), caps.Prefixes...)
	sort.Strings(allowedPrefixes)

	check := func(op, key string) error {
		if _, ok := ops[op]; !ok {
			return cserrors.New(cserrors.CSRuntimeCapDenied, "kv op not allowed")
		}
		for _, p := range allowedPrefixes {
			if strings.HasPrefix(key, p) {
				return nil
			}
		}
		return cserrors.New(cserrors.CSRuntimeCapDenied, "kv prefix not allowed")
	}

	kvObj := rt.NewObject()
	if err := kvObj.Set("get", func(call goja.FunctionCall) goja.Value {
		key := call.Argument(0).String()
		if err := check("get", key); err != nil {
			panic(rt.NewGoError(err))
		}
		value, err := kv.Get(ctx, key)
		if err != nil {
			panic(rt.NewGoError(err))
		}
		if value == "" {
			return goja.Null()
		}
		var decoded any
		if json.Unmarshal([]byte(value), &decoded) == nil {
			return rt.ToValue(decoded)
		}
		return rt.ToValue(value)
	}); err != nil {
		return err
	}
	if err := kvObj.Set("set", func(call goja.FunctionCall) goja.Value {
		key := call.Argument(0).String()
		if err := check("set", key); err != nil {
			panic(rt.NewGoError(err))
		}
		value := JSONString(call.Argument(1).Export())
		ttl := 0
		if len(call.Arguments) >= 3 {
			if opt, ok := call.Argument(2).(*goja.Object); ok {
				if seconds := opt.Get("ttlSeconds"); seconds != nil {
					ttl = int(seconds.ToInteger())
				}
			}
		}
		if err := kv.Set(ctx, key, value, ttl); err != nil {
			panic(rt.NewGoError(err))
		}
		return goja.Undefined()
	}); err != nil {
		return err
	}
	if err := kvObj.Set("del", func(call goja.FunctionCall) goja.Value {
		key := call.Argument(0).String()
		if err := check("del", key); err != nil {
			panic(rt.NewGoError(err))
		}
		if err := kv.Del(ctx, key); err != nil {
			panic(rt.NewGoError(err))
		}
		return goja.Undefined()
	}); err != nil {
		return err
	}
	return csObj.Set("kv", kvObj)
}

func (r *Runner) bindCodeQ(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, caps domain.ManifestCodeQCaps, tenant string) error {
	codeqObj := rt.NewObject()
	allowed := append([]string(nil), caps.PublishTopics...)
	sort.Strings(allowed)

	matches := func(topic string) bool {
		for _, allow := range allowed {
			if strings.HasSuffix(allow, "*") {
				if strings.HasPrefix(topic, strings.TrimSuffix(allow, "*")) {
					return true
				}
				continue
			}
			if topic == allow {
				return true
			}
		}
		return false
	}

	if err := codeqObj.Set("publish", func(call goja.FunctionCall) goja.Value {
		topic := call.Argument(0).String()
		// The platform namespace is checked before the manifest list so a
		// wildcard such as "*" can never open it.
		if IsReservedTopic(topic) {
			panic(rt.NewGoError(cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic is reserved for the platform")))
		}
		if !matches(topic) {
			panic(rt.NewGoError(cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic not allowed")))
		}
		var payload any
		if len(call.Arguments) > 1 {
			payload = call.Argument(1).Export()
		}
		if err := r.codeq.Publish(ctx, tenant, topic, payload); err != nil {
			panic(rt.NewGoError(err))
		}
		return goja.Undefined()
	}); err != nil {
		return err
	}
	return csObj.Set("codeq", codeqObj)
}

func (r *Runner) bindHTTP(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, caps domain.ManifestHTTPCaps) error {
	httpObj := rt.NewObject()
	allow := append([]string(nil), caps.AllowHosts...)
	sort.Strings(allow)

	// matcher is captured per-activation: bindHTTP runs once per
	// invocation so the closure sees the policy that was current at
	// dispatch time. A nil matcher means "no tenant policy" and the
	// runner falls back to the manifest http.allowHosts list — that
	// preserves the legacy v0.1 behaviour for tenants who have not
	// uploaded an EgressPolicy yet (roadmap E6.02).
	matcher := egressMatcherFromContext(ctx)

	isAllowedHost := func(host string) bool {
		for _, h := range allow {
			if strings.EqualFold(host, h) {
				return true
			}
		}
		return false
	}

	if err := httpObj.Set("fetch", func(call goja.FunctionCall) goja.Value {
		rawURL := call.Argument(0).String()
		u, err := url.Parse(rawURL)
		if err != nil {
			panic(rt.NewGoError(err))
		}
		// checkHost is applied to the requested URL and again to every
		// redirect target. The per-tenant egress allowlist runs FIRST so
		// a denial surfaces as CS_EGRESS_DENIED (403) rather than the
		// generic capability-denied 403. The manifest http.allowHosts
		// list and the blocked-address check still run afterwards; the
		// egress matcher only widens the denial surface, never the allow
		// surface. The connection itself is checked again at dial time
		// (egress.DialControl).
		checkHost := func(hostname string) error {
			if matcher != nil && !matcher.Allowed(hostname) {
				return cserrors.New(cserrors.CSEgressDenied, "egress denied: "+matcher.DenyReason(hostname))
			}
			if !isAllowedHost(hostname) {
				return cserrors.New(cserrors.CSRuntimeCapDenied, "http host not allowed")
			}
			if r.allowPrivateIPCheck {
				denied, err := egress.HostBlocked(hostname)
				if err != nil {
					return err
				}
				if denied {
					return cserrors.New(cserrors.CSRuntimeCapDenied, "private ip denied")
				}
			}
			return nil
		}
		if err := checkHost(u.Hostname()); err != nil {
			panic(rt.NewGoError(err))
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			panic(rt.NewGoError(cserrors.New(cserrors.CSRuntimeCapDenied, "http scheme not allowed")))
		}

		opts := readFetchOptions(rt, call.Argument(1))
		reqCtx, cancel := context.WithTimeout(ctx, FetchTimeout(caps.TimeoutMS, opts.timeoutMS))
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, opts.method, rawURL, strings.NewReader(opts.body))
		if err != nil {
			panic(rt.NewGoError(err))
		}
		for k, v := range opts.headers {
			req.Header.Set(k, v)
		}
		// X-CS-Parent-Activation lets the installation's gateway link the
		// activation a call starts to this one. It goes to the gateway's
		// hosts only (cs_invoker_pool.parent_activation_hosts, stamped on
		// ctx with the activation by the invoker), redirects included, and
		// never to another host, whoever set it. See
		// wiki/Operators-Observability.md.
		observability.InjectParentHeader(req, ctx)
		resp, err := FetchClient(r.httpClient, checkHost).Do(req)
		if err != nil {
			panic(rt.NewGoError(err))
		}
		defer resp.Body.Close()
		bytes, _ := io.ReadAll(io.LimitReader(resp.Body, egress.MaxResponseBodyBytes+1))
		if len(bytes) > egress.MaxResponseBodyBytes {
			panic(rt.NewGoError(cserrors.New(cserrors.CSRuntimeCapDenied, "http response body exceeds the host limit")))
		}
		hdr := map[string]string{}
		for k, values := range resp.Header {
			if len(values) > 0 {
				hdr[strings.ToLower(k)] = strings.Join(values, ",")
			}
		}
		ret := map[string]any{
			"status":          resp.StatusCode,
			"headers":         hdr,
			"body":            base64.StdEncoding.EncodeToString(bytes),
			"isBase64Encoded": true,
		}
		return rt.ToValue(ret)
	}); err != nil {
		return err
	}

	return csObj.Set("http", httpObj)
}

// fetchOptions are the options of one cs.http.fetch call. A function may pass
// any of them, or none.
type fetchOptions struct {
	method  string
	headers map[string]string
	body    string
	// timeoutMS is what the call asked for; zero when it asked for nothing.
	timeoutMS int
}

// readFetchOptions reads the options argument of cs.http.fetch. What is
// missing, undefined or null keeps its default: GET, no headers, no body.
func readFetchOptions(rt *goja.Runtime, arg goja.Value) fetchOptions {
	opts := fetchOptions{method: http.MethodGet, headers: map[string]string{}}
	if !present(arg) {
		return opts
	}
	obj := arg.ToObject(rt)
	if m := obj.Get("method"); present(m) {
		opts.method = strings.ToUpper(m.String())
	}
	if b := obj.Get("body"); present(b) {
		opts.body = b.String()
	}
	if h := obj.Get("headers"); present(h) {
		if exported, ok := h.Export().(map[string]any); ok {
			for k, v := range exported {
				opts.headers[k] = fmt.Sprintf("%v", v)
			}
		}
	}
	if t := obj.Get("timeoutMs"); present(t) {
		opts.timeoutMS = int(t.ToInteger())
	}
	return opts
}

// present reports whether v holds a value. goja gives nil for a property an
// object does not have, which is neither undefined nor null.
func present(v goja.Value) bool {
	return v != nil && !goja.IsUndefined(v) && !goja.IsNull(v)
}

func (r *Runner) bindCadence(rt *goja.Runtime, csObj *goja.Object, req domain.InvocationRequest) error {
	cad := rt.NewObject()
	if err := cad.Set("heartbeat", func(call goja.FunctionCall) goja.Value {
		if req.Trigger.Type != "cadence" {
			panic(rt.NewGoError(cserrors.New(cserrors.CSRuntimeCapDenied, "cadence heartbeat only for cadence trigger")))
		}
		return goja.Undefined()
	}); err != nil {
		return err
	}
	// E8.01: cs.cadence.scheduleActivity is a workflow-only API. A
	// cs function running under cs-invoker-pool (i.e., an Activity)
	// must never reach the workflow host's decision recorder; if it
	// tried, the call would have no DecisionTask to attach a
	// decision to and the workflow execution would silently drift
	// from history. Surface a typed capability-denied error so the
	// author gets a clear "this is the wrong runtime" hint instead
	// of an undefined-method TypeError. The real binding (the one
	// that records ScheduleActivityTask decisions) lives in
	// internal/cadence/workflow/executor.go and runs inside the
	// workflow executor's own goja runtime.
	if err := cad.Set("scheduleActivity", func(call goja.FunctionCall) goja.Value {
		panic(rt.NewGoError(cserrors.New(cserrors.CSRuntimeCapDenied, "cs.cadence.scheduleActivity is available only inside Cadence workflows (manifest cadence.kind == \"workflow\")")))
	}); err != nil {
		return err
	}
	return csObj.Set("cadence", cad)
}

// bindEnv exposes the per-activation secret env to user code as
// cs.env.get(name). The map is populated by cs-invoker-pool from the
// configured external secret provider (E6.01) and stamped onto the
// context via runtime.WithEnv. Missing names return null so a function
// can distinguish "unconfigured" from an empty-string value, and
// cs.env.list() returns the declared names (not the values) so a
// function can introspect without leaking material into a result.
func (r *Runner) bindEnv(ctx context.Context, rt *goja.Runtime, csObj *goja.Object) error {
	env := EnvFromContext(ctx)
	envObj := rt.NewObject()
	if err := envObj.Set("get", func(call goja.FunctionCall) goja.Value {
		name := call.Argument(0).String()
		if name == "" {
			return goja.Null()
		}
		v, ok := env[name]
		if !ok {
			return goja.Null()
		}
		return rt.ToValue(v)
	}); err != nil {
		return err
	}
	if err := envObj.Set("list", func(call goja.FunctionCall) goja.Value {
		names := make([]string, 0, len(env))
		for k := range env {
			names = append(names, k)
		}
		sort.Strings(names)
		return rt.ToValue(names)
	}); err != nil {
		return err
	}
	return csObj.Set("env", envObj)
}

func transformESModule(src string) string {
	trimmed := strings.TrimSpace(src)
	if !strings.Contains(trimmed, "export default") {
		return src + "\nif (typeof exports !== 'undefined' && exports.default) { globalThis.__cs_default = exports.default; }\n"
	}
	if match := exportDefaultNamedRegex.FindStringSubmatch(src); len(match) > 2 {
		name := match[2]
		replaced := exportDefaultNamedRegex.ReplaceAllString(src, "${1}function "+name+"(")
		return replaced + "\nglobalThis.__cs_default = " + name + ";\n"
	}
	if exportDefaultAnonRegex.MatchString(src) {
		replaced := exportDefaultAnonRegex.ReplaceAllString(src, "const __cs_default = ${1}function(")
		return replaced + "\nglobalThis.__cs_default = __cs_default;\n"
	}
	replaced := strings.Replace(src, "export default", "const __cs_default =", 1)
	return replaced + "\nglobalThis.__cs_default = __cs_default;\n"
}

type logCollector struct {
	mu        sync.Mutex
	maxBytes  int
	bytesUsed int
	truncated bool
	lines     []string
	// sink, when set, gets each line as it is written.
	sink func(line string)
	// secrets are taken out of each line before it is measured.
	secrets map[string]string
}

func (l *logCollector) keep(line string) {
	l.lines = append(l.lines, line)
	l.bytesUsed += len(line)
	if l.sink != nil {
		l.sink(line)
	}
}

func (l *logCollector) Append(level string, value any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	line := Redact(fmt.Sprintf("[%s] %s", level, JSONString(value)), l.secrets)
	if l.bytesUsed+len(line) > l.maxBytes {
		remaining := l.maxBytes - l.bytesUsed
		if remaining > 0 {
			l.keep(line[:remaining])
		}
		l.truncated = true
		return
	}
	l.keep(line)
}

func (l *logCollector) Logs() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.lines))
	copy(out, l.lines)
	return out
}

func (l *logCollector) Truncated() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.truncated
}

func denyPrivateHost(hostname string) (bool, error) {
	return egress.HostBlocked(hostname)
}

// selectRunner returns the registered Executor for a non-cs-js
// runtime, or nil to indicate the caller should use the cs-js fast
// path. The cs-js runtime is the implicit default and lives on
// *Runner itself, so we deliberately skip the registry lookup for
// it — there is no SimpleHandler-to-Executor coercion to do, and
// returning *Runner here would cause an infinite recursion on
// Execute. Adapter packages (internal/runtime/wasm, internal/runtime/
// python) register their Executor with DefaultRegistry via init()
// functions, so a blank import of the package is enough to wire in
// the runtime.
func selectRunner(runtime string) Executor {
	if isCSJS(runtime) {
		return nil
	}
	handler, ok := DefaultRegistry.Lookup(runtime)
	if !ok || handler == nil {
		return nil
	}
	exec, ok := handler.(Executor)
	if !ok {
		// A SimpleHandler is registered for the runtime name (so the
		// control plane accepts publishes) but no concrete Executor
		// is installed in this binary. Caller surfaces this as
		// CS_RUNTIME_UNSUPPORTED.
		return nil
	}
	return exec
}

// isCSJS reports whether the runtime identifier means "the in-tree
// cs-js Goja path implemented on *Runner". Empty string is the v0.1
// implicit default and resolves to cs-js (manifests pre-dating the
// runtime discriminator round-trip unchanged).
func isCSJS(runtime string) bool {
	return runtime == "" || runtime == domain.RuntimeCSJS
}

func isPrivateIP(ip net.IP) bool {
	return egress.IsBlockedIP(ip)
}
