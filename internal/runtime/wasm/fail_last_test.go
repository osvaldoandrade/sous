package wasm

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// letThroughJS runs, under ctx, a cs-js function that makes call and does
// not catch what it throws, under manifest, with runner.
func letThroughJS(t *testing.T, ctx context.Context, runner *rt.Runner, manifest domain.Manifest, call string) rt.ExecutionOutput {
	t.Helper()
	manifest.Runtime, manifest.Entry = domain.RuntimeCSJS, "function.js"
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	js, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": raw, "function.js": []byte("export default function () { " + call + " }")})
	if err != nil {
		t.Fatal(err)
	}
	return runner.Execute(ctx, js, invocation(2*time.Second))
}

// sameFailure reports whether two invocations failed the same way, in what
// every runtime must agree on: the status, the code they resolved to, the
// type of the error, the code the function chose and its word on retrying.
func sameFailure(a, b rt.ExecutionOutput) bool {
	if a.Error == nil || b.Error == nil {
		return false
	}
	sameRetry := (a.Error.Retryable == nil) == (b.Error.Retryable == nil) && (a.Error.Retryable == nil || *a.Error.Retryable == *b.Error.Retryable)
	return a.Status == b.Status && a.ResolvedCode == b.ResolvedCode && a.Error.Type == b.Error.Type && a.Error.Code == b.Error.Code && sameRetry
}

// A module fails with the last failure of a host call through cs_fail_last,
// as a cs-js function fails that lets the error of that call through: the
// same type, the code it resolves to, and, for a function cs.invoke called
// that failed on purpose, that function's code and word on retrying. The
// message is the error of the call, "CODE: what happened"; nothing goes to
// the log; and cs_fail_last does not return.
func TestAModuleFailsWithTheLastFailureOfAHostCall(t *testing.T) {
	no := false
	declined := &callsInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "error", Error: &domain.InvocationError{
		Type: "Exception", Message: "the card was declined", Code: "CARD_DECLINED", Retryable: &no,
	}}}
	matcher, err := egress.Compile(egress.Policy{DefaultDeny: true})
	if err != nil {
		t.Fatal(err)
	}
	manifest := defaultManifest()
	manifest.Capabilities.Invoke = charging()
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		wasm    func(g *guest)
		js      string
		errType string
		code    cserrors.Code
		message string
	}{
		{"a refusal of the manifest", t.Context(), func(g *guest) {
			g.call("cs_kv_get2", append(g.text("other:a"), at(g.buffer(8)))...)
		}, `cs.kv.get("other:a")`, rt.ErrorTypeException, cserrors.CSRuntimeException, "CS_RUNTIME_CAPABILITY_DENIED: kv prefix not allowed"},
		{"a refusal of the egress policy", rt.WithEgressMatcher(t.Context(), matcher), func(g *guest) {
			g.call("cs_http_fetch2", append(g.text(`{"url":"http://127.0.0.1/"}`), at(g.buffer(8)))...)
		}, `cs.http.fetch("http://127.0.0.1/")`, rt.ErrorTypeEgressDenied, cserrors.CSEgressDenied, "CS_EGRESS_DENIED"},
		{"a called function that chose to fail", t.Context(), func(g *guest) {
			g.call("cs_invoke", append(g.text(`{"ref":"billing/charge@prod"}`), at(g.buffer(8)))...)
		}, `cs.invoke("billing/charge@prod")`, rt.ErrorTypeException, cserrors.CSRuntimeException, "CS_INVOKE_FAILED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := rt.NewMemoryKV()
			g := newGuest()
			tc.wasm(g)
			g.call("cs_fail_last")
			g.call("cs_kv_set", append(append(g.text("ctr:after"), g.text("1")...), wasmmod.I32Const(0))...)
			fromWasm, _ := g.run(tc.ctx, t, New(rt.Wiring{KV: kv, Invoker: declined, MaxResultBytes: 4 << 20}), manifest)
			fromJS := letThroughJS(t, tc.ctx, rt.New(rt.Wiring{KV: rt.NewMemoryKV(), Invoker: declined}, nil), manifest, tc.js)
			if fromWasm.Status != "error" || fromWasm.Error == nil || fromWasm.Error.Type != tc.errType || fromWasm.ResolvedCode != tc.code ||
				!strings.HasPrefix(fromWasm.Error.Message, tc.message) || len(fromWasm.Logs) != 0 {
				t.Fatalf("cs-wasm: %s %s %+v, logs %q", fromWasm.Status, fromWasm.ResolvedCode, fromWasm.Error, fromWasm.Logs)
			}
			if !sameFailure(fromWasm, fromJS) {
				t.Errorf("cs-wasm failed with %s %+v, cs-js with %s %+v", fromWasm.ResolvedCode, fromWasm.Error, fromJS.ResolvedCode, fromJS.Error)
			}
			if after, _ := rt.ScopeKV(kv, "t_abc123").Get(t.Context(), "ctr:after"); after != "" {
				t.Error("the module went on after cs_fail_last")
			}
		})
	}
}

// The last failure stays the last after calls that succeed; before any call
// failed, cs_fail_last ends the invocation with a validation failure that
// says so.
func TestCsFailLastFailsWithTheLastFailure(t *testing.T) {
	g := newGuest()
	g.call("cs_kv_get2", append(g.text("other:a"), at(g.buffer(8)))...)
	g.call("cs_kv_set", append(append(g.text("ctr:a"), g.text("1")...), wasmmod.I32Const(0))...)
	g.call("cs_fail_last")
	out, _ := g.run(t.Context(), t, guestRunner(nil, nil), defaultManifest())
	if out.Error == nil || !strings.HasPrefix(out.Error.Message, "CS_RUNTIME_CAPABILITY_DENIED: kv prefix not allowed") {
		t.Fatalf("after a call that succeeded: %s %+v", out.Status, out.Error)
	}

	none := newGuest()
	none.call("cs_fail_last")
	out, _ = none.run(t.Context(), t, guestRunner(nil, nil), defaultManifest())
	if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeException || out.Error.Code != "" ||
		!strings.Contains(out.Error.Message, string(cserrors.CSValidationFailed)) || !strings.Contains(out.Error.Message, "no host call failed") {
		t.Fatalf("before any failure: %s %+v", out.Status, out.Error)
	}
}
