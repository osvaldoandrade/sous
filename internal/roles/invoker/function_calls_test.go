package invoker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/hostservices"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/worker"
)

// calling makes the bench's runtimes run the calls of cs.invoke through its
// executor, as New wires them.
func (b *bench) calling() {
	b.t.Helper()
	wiring := runtime.Wiring{
		KV: hostservices.NewKV(b.store), CodeQ: hostservices.NewPublisher(b.broker, config.Config{}), Invoker: b.exec.functionCalls(),
		MaxResultBytes: 256 * 1024, MaxErrorBytes: 64 * 1024, MaxLogBytes: 1024 * 1024,
	}
	b.exec.runner = runtime.New(wiring, testRuntimes(wiring))
}

// publishCalling stores a function of testTenant as version 1 behind the
// alias "prod", whose manifest lets it call the functions calls lists.
func (b *bench) publishCalling(name, script string, cfg domain.VersionConfig, calls ...string) {
	b.t.Helper()
	manifest := defaultInvokerManifest()
	manifest.Limits.TimeoutMS = cfg.TimeoutMS
	if len(calls) > 0 {
		manifest.Capabilities.Invoke = &domain.ManifestInvokeCaps{Functions: calls}
	}
	raw, sha := buildInvokerBundleWithManifest(b.t, manifest, script)
	cfg.MaxConcurrency = max(1, cfg.MaxConcurrency)
	b.createFunction(testTenant, name)
	err := b.store.PublishVersion(context.Background(), persistence.Publication{
		Tenant: testTenant, Namespace: "default", Function: name, DraftID: "d-" + name, Alias: "prod", Bundle: raw,
		Version: domain.Version{Version: 1, SHA256: sha, Config: cfg},
	})
	if err != nil {
		b.t.Fatal(err)
	}
}

// echoCaller answers what callee answered, as JSON, and catches the error
// of the call into {"error": message}.
func echoCaller(callee string) string {
	return fmt.Sprintf(`export default function(event, ctx) {
  try {
    return { statusCode: 200, body: JSON.stringify({ answer: cs.invoke(%q, { n: 1 }).json(), me: ctx.activation_id }) };
  } catch (e) {
    return { statusCode: 200, body: JSON.stringify({ error: String(e.message), me: ctx.activation_id }) };
  }
}`, callee)
}

// describing answers what it was called with: its event, its trigger and its
// principal.
const describing = `export default function(event, ctx) {
  return { event, trigger: ctx.trigger, principal: ctx.principal, secret: cs.env.get("TOKEN") };
}`

type echoed struct {
	Answer struct {
		Event   map[string]any   `json:"event"`
		Trigger domain.Trigger   `json:"trigger"`
		Who     domain.Principal `json:"principal"`
		Secret  *string          `json:"secret"`
	} `json:"answer"`
	Error string `json:"error"`
	Me    string `json:"me"`
}

func readEchoed(t *testing.T, result domain.InvocationResult) echoed {
	t.Helper()
	if result.Status != "success" || result.Result == nil {
		t.Fatalf("the caller: %+v %+v", result, result.Error)
	}
	var got echoed
	if err := json.Unmarshal([]byte(result.Result.Body), &got); err != nil {
		t.Fatalf("%v: %s", err, result.Result.Body)
	}
	return got
}

// callingInProcesses makes the bench run every invocation in a process of
// its own, whose calls of cs.invoke the executor serves, as New wires them.
func (b *bench) callingInProcesses() {
	b.t.Helper()
	b.exec.metrics = observability.NewMetrics()
	pool, err := worker.New(worker.Config{
		Spare: 2, Keep: 8, KV: hostservices.NewKV(b.store), CodeQ: hostservices.NewPublisher(b.broker, config.Config{}), Invoker: b.exec.functionCalls(),
		MaxResultBytes: 256 * 1024, MaxErrorBytes: 64 * 1024, MaxLogBytes: 1024 * 1024,
		Logger: b.exec.logger, Started: b.exec.metrics.FunctionProcess, Stopped: b.exec.metrics.FunctionStopped,
	})
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(pool.Close)
	b.exec.workers = pool
}

// callsInBothModes runs test with functions inside the invoker and with a
// process for each.
func callsInBothModes(t *testing.T, change func(*config.Config), test func(t *testing.T, b *bench)) {
	t.Run("in the invoker", func(t *testing.T) {
		b := newBench(t, change)
		b.calling()
		test(t, b)
	})
	t.Run("a process per function", func(t *testing.T) {
		b := newBench(t, change)
		b.callingInProcesses()
		test(t, b)
	})
}

// A function calls another and gets its answer. The other runs as an
// activation of its own, a child of the caller's in the tree, with the
// trigger invoke, the calling function as its principal and its own secrets,
// never the caller's.
func TestAFunctionCallsAnother(t *testing.T) {
	callsInBothModes(t, nil, func(t *testing.T, b *bench) {
		b.exec.secretsProvider = secretsmemory.New(map[string]string{testTenant + "/app/token": "s3cr3t"})
		b.publishCalling("caller", echoCaller("callee@prod"), domain.VersionConfig{TimeoutMS: 5000, Secrets: []string{"TOKEN=app/token"}}, "callee")
		b.publishCalling("callee", describing, domain.VersionConfig{TimeoutMS: 5000})

		req := waiting("caller", 5*time.Second)
		got := readEchoed(t, mustInvoke(t, b, req))
		if got.Error != "" || got.Answer.Event["n"] != float64(1) || got.Answer.Secret != nil {
			t.Fatalf("the caller saw %+v", got)
		}
		if got.Answer.Trigger.Type != domain.TriggerInvoke || got.Answer.Trigger.Source["parent_activation_id"] != req.ActivationID ||
			got.Answer.Trigger.Source["root_activation_id"] != req.ActivationID || got.Answer.Trigger.Source["depth"] != float64(1) {
			t.Fatalf("the callee was started by %+v", got.Answer.Trigger)
		}
		if got.Answer.Who.Sub != "function:default/caller" || len(got.Answer.Who.Roles) != 0 {
			t.Fatalf("the callee was invoked as %+v", got.Answer.Who)
		}

		// Both activations are on record, the callee under the caller.
		children, err := b.store.GetActivationChildren(t.Context(), testTenant, req.ActivationID)
		if err != nil || len(children) != 1 {
			t.Fatalf("the children of the caller: %v, %v", children, err)
		}
		callee, err := b.store.GetActivation(t.Context(), testTenant, children[0])
		if err != nil || callee.Function != "callee" || callee.Status != "success" || callee.Trigger.Type != domain.TriggerInvoke ||
			callee.ParentActivationID != req.ActivationID || callee.RootActivationID != req.ActivationID || callee.ResolvedVersion != 1 {
			t.Fatalf("the callee's activation: %+v, %v", callee, err)
		}
		caller, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
		if err != nil || caller.Status != "success" || caller.RootActivationID != req.ActivationID {
			t.Fatalf("the caller's activation: %+v, %v", caller, err)
		}
	})
}

func mustInvoke(t *testing.T, b *bench, req domain.InvocationRequest) domain.InvocationResult {
	t.Helper()
	result, err := b.exec.Invoke(t.Context(), req)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	return result
}

// Functions that call each other end at the depth limit: the call that would
// go deeper fails with CS_INVOKE_DEPTH_EXCEEDED, and nothing past it runs.
func TestFunctionsThatCallEachOtherEndAtTheDepthLimit(t *testing.T) {
	limited := func(cfg *config.Config) { cfg.CSInvokerPool.Limits.InvokeDepth = 3 }
	callsInBothModes(t, limited, func(t *testing.T, b *bench) {
		b.shareTenants(8)
		// ping calls pong, which calls ping, and so on, each one level down.
		for name, other := range map[string]string{"ping": "pong", "pong": "ping"} {
			b.publishCalling(name, fmt.Sprintf(`export default function(event, ctx) {
  try {
    return { statusCode: 200, body: JSON.stringify({ trail: [ctx.function].concat(cs.invoke(%q, {}).json().trail) }) };
  } catch (e) {
    return { statusCode: 200, body: JSON.stringify({ trail: [ctx.function, String(e.message)] }) };
  }
}`, other+"@prod"), domain.VersionConfig{TimeoutMS: 10_000, MaxConcurrency: 4}, other)
		}
		result := mustInvoke(t, b, waiting("ping", 10*time.Second))
		var got struct {
			Trail []string `json:"trail"`
		}
		if err := json.Unmarshal([]byte(result.Result.Body), &got); err != nil {
			t.Fatal(err)
		}
		// ping at depth 0, pong 1, ping 2, pong 3, whose call is refused.
		if len(got.Trail) != 5 || strings.Join(got.Trail[:4], ",") != "ping,pong,ping,pong" || !strings.Contains(got.Trail[4], string(cserrors.CSInvokeDepthExceeded)) {
			t.Fatalf("the trail is %q", got.Trail)
		}
	})
}

// A caller holds its place while its callee needs one: with one place in the
// invoker, or one max_concurrency place of a function that calls itself, the
// call fails at once with CS_CONCURRENCY_LIMIT instead of waiting until the
// deadline.
func TestACallFindsNoRoomAtOnce(t *testing.T) {
	onePlace := func(cfg *config.Config) { cfg.CSInvokerPool.Workers.MaxInflight = 1 }
	callsInBothModes(t, onePlace, func(t *testing.T, b *bench) {
		b.shareTenants(8)
		b.publishCalling("caller", echoCaller("callee@prod"), domain.VersionConfig{TimeoutMS: 10_000}, "callee")
		b.publishCalling("callee", describing, domain.VersionConfig{TimeoutMS: 10_000})
		started := time.Now()
		got := readEchoed(t, mustInvoke(t, b, waiting("caller", 10*time.Second)))
		if !strings.Contains(got.Error, string(cserrors.CSConcurrencyLimit)) || time.Since(started) > 3*time.Second {
			t.Fatalf("a call without room answered %+v after %v", got, time.Since(started))
		}
	})
	callsInBothModes(t, nil, func(t *testing.T, b *bench) {
		b.publishCalling("self", echoCaller("self@prod"), domain.VersionConfig{TimeoutMS: 10_000, MaxConcurrency: 1}, "self")
		started := time.Now()
		got := readEchoed(t, mustInvoke(t, b, waiting("self", 10*time.Second)))
		if !strings.Contains(got.Error, string(cserrors.CSConcurrencyLimit)) || time.Since(started) > 3*time.Second {
			t.Fatalf("a function at max_concurrency that calls itself answered %+v after %v", got, time.Since(started))
		}
	})
}

// A callee's failure that the caller lets through fails the caller, with an
// error that names the callee's.
func TestACallerFailsWithItsCallee(t *testing.T) {
	callsInBothModes(t, nil, func(t *testing.T, b *bench) {
		b.publishCalling("thrower", `export default function() { throw new Error("boom"); }`, domain.VersionConfig{TimeoutMS: 5000})
		b.publishCalling("plain", `export default function() { return cs.invoke("thrower@prod"); }`, domain.VersionConfig{TimeoutMS: 5000}, "thrower")

		result := mustInvoke(t, b, waiting("plain", 5*time.Second))
		if result.Status != "error" || result.Error.Type != "Exception" || !strings.Contains(result.Error.Message, string(cserrors.CSInvokeFailed)) || !strings.Contains(result.Error.Message, "boom") {
			t.Fatalf("a caller of a function that threw: %+v %+v", result, result.Error)
		}
	})
}

// A caller that stops stops its callee: the callee's activation ends
// canceled, long before its own timeout.
func TestStoppingACallerStopsItsCallee(t *testing.T) {
	callsInBothModes(t, nil, func(t *testing.T, b *bench) {
		b.publishCalling("caller", `export default function() { return cs.invoke("spinner@prod"); }`, domain.VersionConfig{TimeoutMS: 20_000}, "spinner")
		b.publishCalling("spinner", `export default function() { for (;;) {} }`, domain.VersionConfig{TimeoutMS: 20_000})
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(500*time.Millisecond, cancel)
		req := waiting("caller", 20*time.Second)
		started := time.Now()
		_, _ = b.exec.Invoke(ctx, req)
		if took := time.Since(started); took > 5*time.Second {
			t.Fatalf("the canceled caller took %v", took)
		}
		var children []string
		deadline := time.Now().Add(5 * time.Second)
		for len(children) == 0 && time.Now().Before(deadline) {
			children, _ = b.store.GetActivationChildren(t.Context(), testTenant, req.ActivationID)
			time.Sleep(20 * time.Millisecond)
		}
		if len(children) != 1 {
			t.Fatalf("the caller has the children %v", children)
		}
		var callee domain.Activation
		for time.Now().Before(deadline) {
			callee, _ = b.store.GetActivation(t.Context(), testTenant, children[0])
			if callee.Status == "error" {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if callee.Status != "error" || callee.Error == nil || callee.Error.Type != runtime.ErrorTypeCanceled || callee.DurationMS > 5000 {
			t.Fatalf("the callee of a canceled caller: %+v %+v", callee, callee.Error)
		}
	})
}

// The runtimes of the invoker serve the calls of cs.invoke through its own
// executor, at the depth the configuration allows.
func TestTheInvokerServesTheCallsOfFunctions(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	cfg.CSInvokerPool.Isolation.Mode = config.IsolationNone
	installation, err := invoke.NewInstallation(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wiring runtime.Wiring
	e, err := New(roles.Deps{
		Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil), Installation: installation,
		Runtimes: func(w runtime.Wiring) *runtime.Registry {
			wiring = w
			return testRuntimes(w)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, ok := wiring.Invoker.(*invocation.Nested); !ok {
		t.Fatalf("the runtimes run the calls of functions through %T", wiring.Invoker)
	}
}
