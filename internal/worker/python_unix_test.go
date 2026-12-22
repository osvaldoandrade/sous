//go:build unix

package worker

import (
	"encoding/json"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A cs-python function in a process of its own makes its host calls through
// the process, which serves its bridge, and the invoker, which checks each
// again against the manifest: a call the manifest does not allow fails with
// CS_RUNTIME_CAPABILITY_DENIED and reaches no service, and one it allows is
// carried out.
func TestTheCallsOfAPythonFunctionInItsProcessAreChecked(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	manifest := manifestFor(domain.RuntimeCSPython, 64)
	manifest.Capabilities.KV.Ops = []string{domain.KVOpGet}
	manifest.Capabilities.Invoke = &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": raw, "function.py": []byte(`
import cs
def handler(event, ctx):
    refused = {}
    for name, call in (
        ("a key outside the prefixes", lambda: cs.kv.get("other:a")),
        ("an op the manifest does not grant", lambda: cs.kv.set("app:a", 1)),
        ("a topic the manifest does not list", lambda: cs.codeq.publish("orders", {})),
        ("a topic of the platform", lambda: cs.codeq.publish("cs.invoke", {})),
        ("a function the manifest does not list", lambda: cs.invoke("refund@prod")),
        ("a heartbeat outside a Cadence activity", lambda: cs.cadence.heartbeat()),
    ):
        try:
            call()
            refused[name] = "allowed"
        except cs.HostError as e:
            refused[name] = e.code
    cs.kv.get("app:a")
    cs.codeq.publish("jobs.made", {"n": 1})
    return {"refused": refused, "called": cs.invoke("billing/charge")["statusCode"]}
`)})
	if err != nil {
		t.Fatal(err)
	}
	invoker := &waitingInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "success", Result: &domain.FunctionResponse{StatusCode: 201}}}
	h := newHarness(t, func(c *Config) { c.Invoker = invoker })
	out := h.run(t.Context(), t, jobFor("acme", b, 64, 20*time.Second))
	if out.Status != "success" || out.Result == nil {
		t.Fatalf("outcome = %s %+v, logs %q", out.Status, out.Error, out.Logs)
	}
	var got struct {
		Refused map[string]string `json:"refused"`
		Called  int               `json:"called"`
	}
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	for name, code := range got.Refused {
		if code != string(cserrors.CSRuntimeCapDenied) {
			t.Errorf("%s: %s", name, code)
		}
	}
	if len(got.Refused) != 6 || got.Called != 201 {
		t.Fatalf("the function got %+v", got)
	}
	h.kv.mu.Lock()
	keys := append([]string(nil), h.kv.calls...)
	h.kv.mu.Unlock()
	h.codeq.mu.Lock()
	published := append([]string(nil), h.codeq.published...)
	h.codeq.mu.Unlock()
	if !reflect.DeepEqual(keys, []string{"get acme app:a"}) || len(published) != 1 || len(invoker.calls) != 1 || invoker.calls[0].Ref.Function != "charge" {
		t.Fatalf("the services were reached with keys %q, messages %q, calls %+v", keys, published, invoker.calls)
	}
}
