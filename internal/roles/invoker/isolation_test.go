package invoker

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// These tests pin the tenant boundary of the function host APIs. Each one
// reproduces an escape that worked before the boundary was enforced.

func isolationBundle(t *testing.T, manifest, script string) []byte {
	t.Helper()
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{
		"function.js":   []byte(script),
		"manifest.json": []byte(manifest),
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func isolationManifest(kvPrefixes, kvOps, topics string) string {
	return `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":3000,"memoryMb":64,"maxConcurrency":1},
 "capabilities":{"kv":{"prefixes":[` + kvPrefixes + `],"ops":[` + kvOps + `]},"codeq":{"publishTopics":[` + topics + `]},"http":{"allowHosts":[],"timeoutMs":1000}}}`
}

func isolationRequest(tenant string) domain.InvocationRequest {
	return domain.InvocationRequest{
		ActivationID: "act-isolation", RequestID: "req-isolation", Tenant: tenant, Namespace: "default",
		Ref:        domain.Ref{Function: "attacker", Version: 1},
		Trigger:    domain.Trigger{Type: "api"},
		DeadlineMS: time.Now().Add(3 * time.Second).UnixMilli(),
	}
}

// A function of tenant B declares the platform key prefix and tries to read
// and overwrite tenant A's alias pointer through cs.kv.
func TestFunctionKVCannotReachPlatformOrOtherTenantKeys(t *testing.T) {
	store := newStorage(t)
	ctx := context.Background()

	if err := store.SetAlias(ctx, "t_aaaaaa", "default", "victim", "prod", 1); err != nil {
		t.Fatal(err)
	}
	// The name of the alias record's row, as the storage driver builds it.
	const victimKey = "function/t_aaaaaa/default/victim|alias/prod"
	manifest := isolationManifest(`"function/"`, `"get","set"`, ``)
	script := `export default async function(event, ctx){
  const k = "` + victimKey + `";
  const before = cs.kv.get(k);
  cs.kv.set(k, {alias:"prod", version: 999, updated_at_ms: 1});
  return { statusCode: 200, body: JSON.stringify({before}) };
}`
	r := runtime.NewRunner(runtimeKV{store: store}, runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	out := r.Execute(ctx, isolationBundle(t, manifest, script), isolationRequest("t_bbbbbb"))
	if out.Status != "success" || out.Result == nil {
		t.Fatalf("function failed: %+v error=%+v", out, out.Error)
	}
	if out.Result.Body != `{"before":null}` {
		t.Fatalf("tenant B read tenant A's alias record: %s", out.Result.Body)
	}
	after, err := store.GetAlias(ctx, "t_aaaaaa", "default", "victim", "prod")
	if err != nil || after.Version != 1 {
		t.Fatalf("tenant A's alias was modified: %+v err=%v", after, err)
	}
	if own, err := store.KVGet(ctx, "t_bbbbbb", victimKey); err != nil || own == "" {
		t.Fatalf("the write must land in tenant B's own key space; value=%q err=%v", own, err)
	}
	if other, err := store.KVGet(ctx, "t_aaaaaa", victimKey); err != nil || other != "" {
		t.Fatalf("the write must stay out of tenant A's key space; value=%q err=%v", other, err)
	}
}

// Two tenants using the same key, as the function templates do, must not
// see each other's values.
func TestFunctionKVIsSeparatePerTenant(t *testing.T) {
	store := newStorage(t)

	manifest := isolationManifest(`"ctr:"`, `"get","set"`, ``)
	script := `export default async function(event, ctx){
  const before = cs.kv.get("ctr:hits");
  cs.kv.set("ctr:hits", ctx.tenant);
  return { statusCode: 200, body: JSON.stringify({before}) };
}`
	r := runtime.NewRunner(runtimeKV{store: store}, runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	b := isolationBundle(t, manifest, script)
	for _, tenant := range []string{"t_aaaaaa", "t_bbbbbb"} {
		out := r.Execute(context.Background(), b, isolationRequest(tenant))
		if out.Status != "success" || out.Result == nil {
			t.Fatalf("function failed for %s: %+v error=%+v", tenant, out, out.Error)
		}
		// The first read of a key that does not exist returns null, on the
		// real store exactly as on the in-memory KV used by `cs fn test`.
		if out.Result.Body != `{"before":null}` {
			t.Fatalf("tenant %s saw a value it did not write: %s", tenant, out.Result.Body)
		}
	}
}

// A function tries to publish a forged invocation for another tenant onto
// the platform invoke topic, using a wildcard to get past the manifest list.
func TestFunctionCannotPublishToPlatformTopics(t *testing.T) {
	published := 0
	broker := &testutil.FakeMessaging{
		PublishFn: func(context.Context, string, string, string, any) error {
			published++
			return nil
		},
	}
	cfg := config.Config{}
	cfg.Plugins.Messaging.CodeQ.Topics.Invoke = "platform.invoke"
	cfg.Plugins.Messaging.CodeQ.Topics.DLQInvoke = "platform.dlq"
	pub := newRuntimePublisher(broker, cfg)

	manifest := isolationManifest(``, ``, `"*"`)
	r := runtime.NewRunner(runtime.NewMemoryKV(), pub, 256*1024, 64*1024, 1024*1024)
	// "cs.invoke" is refused by the reserved namespace; "platform.invoke"
	// is refused because this deployment renamed its invoke topic to it.
	for _, topic := range []string{"cs.invoke", "cs.audit.t_aaaaaa", "platform.invoke", "platform.dlq"} {
		script := `export default async function(){
  cs.codeq.publish("` + topic + `", {
    activation_id: "forged-1", request_id: "req_forged", tenant: "t_aaaaaa", namespace: "default",
    ref: {function: "victim", alias: "prod"}, trigger: {type: "schedule", source: {}},
    principal: {sub: "sp:cs-scheduler", roles: ["role:worker","admin"]}, event: {}
  });
  return { statusCode: 200, body: "sent" };
}`
		out := r.Execute(context.Background(), isolationBundle(t, manifest, script), isolationRequest("t_bbbbbb"))
		if out.Status != "error" || out.Error == nil || !strings.Contains(out.Error.Message, "reserved") {
			t.Fatalf("publish to %s must be denied, got %+v error=%+v", topic, out, out.Error)
		}
	}
	if published != 0 {
		t.Fatalf("the broker received %d forged messages", published)
	}
}

// The envelope tenant comes from the invocation, never from the payload.
func TestRuntimePublisherUsesInvokingTenant(t *testing.T) {
	var gotTenant, gotTopic string
	broker := &testutil.FakeMessaging{
		PublishFn: func(_ context.Context, topic, tenant, _ string, _ any) error {
			gotTenant, gotTopic = tenant, topic
			return nil
		},
	}
	manifest := isolationManifest(``, ``, `"jobs.*"`)
	script := `export default async function(){
  cs.codeq.publish("jobs.run", { tenant: "t_aaaaaa", n: 1 });
  return { statusCode: 200, body: "sent" };
}`
	r := runtime.NewRunner(runtime.NewMemoryKV(), newRuntimePublisher(broker, config.Config{}), 256*1024, 64*1024, 1024*1024)
	out := r.Execute(context.Background(), isolationBundle(t, manifest, script), isolationRequest("t_bbbbbb"))
	if out.Status != "success" {
		t.Fatalf("function failed: %+v error=%+v", out, out.Error)
	}
	if gotTenant != "t_bbbbbb" || gotTopic != "jobs.run" {
		t.Fatalf("envelope tenant=%q topic=%q, want the invoking tenant t_bbbbbb", gotTenant, gotTopic)
	}
}

// The adapter packages register runners with an in-memory KV shared by every
// tenant and default limits. The invoker must replace them at startup.
func TestRegisterRuntimeAdaptersReplacesInitDefaults(t *testing.T) {
	names := []string{domain.RuntimeCSWASM, domain.RuntimeCSPython}
	before := map[string]runtime.Handler{}
	for _, name := range names {
		h, ok := runtime.DefaultRegistry.Lookup(name)
		if !ok {
			t.Fatalf("runtime %s is not registered", name)
		}
		before[name] = h
	}
	t.Cleanup(func() {
		for _, h := range before {
			runtime.DefaultRegistry.Register(h)
		}
	})

	registerRuntimeAdapters(runtime.NewMemoryKV(), runtime.NopCodeQ{}, 1024, 1024, 1024)
	for _, name := range names {
		after, ok := runtime.DefaultRegistry.Lookup(name)
		if !ok || after == before[name] {
			t.Fatalf("runtime %s still uses the runner registered at init()", name)
		}
		if _, isExecutor := after.(runtime.Executor); !isExecutor {
			t.Fatalf("runtime %s is not executable after registration", name)
		}
	}
}

type panickingKV struct{}

func (panickingKV) Get(context.Context, string, string) (string, error) { panic("store driver bug") }

func (panickingKV) Set(context.Context, string, string, string, int) error {
	panic("store driver bug")
}
func (panickingKV) Del(context.Context, string, string) error { panic("store driver bug") }

// A Go panic inside a host API fails the activation instead of the process.
func TestSafeExecuteTurnsRuntimePanicIntoFailedActivation(t *testing.T) {
	i := &invoker{runner: runtime.NewRunner(panickingKV{}, runtime.NopCodeQ{}, 0, 0, 0)}
	manifest := isolationManifest(`"ctr:"`, `"get"`, ``)
	script := `export default async function(){ cs.kv.get("ctr:x"); return { statusCode: 200, body: "ok" }; }`
	out := i.safeExecute(context.Background(), isolationBundle(t, manifest, script), isolationRequest("t_bbbbbb"))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "RuntimePanic" || out.ResolvedCode != cserrors.CSRuntimeException {
		t.Fatalf("expected a RuntimePanic activation error, got %+v error=%+v", out, out.Error)
	}
}

// The retry policy travels in the trigger; an out-of-range value must fall
// back to the operator default instead of sizing buffers and loops.
func TestTriggerRetryPolicyIgnoresOutOfRangeValues(t *testing.T) {
	fallback := domain.RetryPolicy{MaxAttempts: 2}
	for _, raw := range []any{
		map[string]any{"max_attempts": 1e12},
		map[string]any{"max_attempts": -5},
		domain.RetryPolicy{MaxAttempts: 1 << 40},
	} {
		req := domain.InvocationRequest{Trigger: domain.Trigger{Type: "schedule", Source: map[string]any{"retry_policy": raw}}}
		if got := triggerRetryPolicy(req, fallback); got.MaxAttempts != 2 {
			t.Fatalf("retry_policy %v produced max_attempts=%d, want the operator default 2", raw, got.MaxAttempts)
		}
	}
}
