//go:build unix

package worker

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// waitingInvoker is a FunctionInvoker that records the calls it serves, and
// answers result, or waits for the end of the call when block is set and
// says how it ended.
type waitingInvoker struct {
	mu      sync.Mutex
	callers []domain.InvocationRequest
	calls   []domain.FunctionCall
	result  domain.InvocationResult
	err     error
	block   bool
	ended   chan error
}

func (w *waitingInvoker) InvokeFunction(ctx context.Context, caller domain.InvocationRequest, call domain.FunctionCall) (domain.InvocationResult, error) {
	w.mu.Lock()
	w.callers = append(w.callers, caller)
	w.calls = append(w.calls, call)
	w.mu.Unlock()
	if w.block {
		<-ctx.Done()
		w.ended <- ctx.Err()
		return domain.InvocationResult{}, ctx.Err()
	}
	return w.result, w.err
}

// invokeBundle is a cs-js function that may call billing/charge.
func invokeBundle(t *testing.T, source string) []byte {
	t.Helper()
	manifest := manifestFor(domain.RuntimeCSJS, 64)
	manifest.Capabilities.Invoke = &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(source), "manifest.json": raw})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// A function in a process of its own calls another through the invoker: the
// call crosses the process with its ref, event and timeout, the invoker
// serves it for the invocation it gave the process, and what the other
// function answered, or how it failed, crosses back.
func TestACallOfAnotherFunctionCrossesTheProcess(t *testing.T) {
	no := false
	invoker := &waitingInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "success", Result: &domain.FunctionResponse{
		StatusCode: 201, Headers: map[string]string{"content-type": "application/json"}, Body: `{"total":42}`,
	}}}
	h := newHarness(t, func(c *Config) { c.Invoker = invoker })
	raw := invokeBundle(t, `export default function() {
  const res = cs.invoke("billing/charge@prod", { amount: 7 }, { timeoutMs: 900 });
  return { statusCode: 200, body: JSON.stringify({ status: res.statusCode, total: res.json().total, activation: res.activationId }) };
}`)
	job := jobFor("acme", raw, 64, 10*time.Second)
	out := h.run(t.Context(), t, job)
	if out.Status != "success" || out.Result == nil || out.Result.Body != `{"status":201,"total":42,"activation":"act-callee"}` {
		t.Fatalf("outcome = %s %+v %+v", out.Status, out.Result, out.Error)
	}
	if len(invoker.calls) != 1 || invoker.callers[0].ActivationID != job.Request.ActivationID || invoker.callers[0].Tenant != "acme" {
		t.Fatalf("the invoker served %d calls, for %+v", len(invoker.calls), invoker.callers)
	}
	if call := invoker.calls[0]; call.Namespace != "billing" || call.Ref != (domain.Ref{Function: "charge", Alias: "prod"}) || call.TimeoutMS != 900 {
		t.Fatalf("the call = %+v", call)
	}

	// A failure the other function chose crosses with its code; a refusal of
	// the invoker with its own.
	invoker.result = domain.InvocationResult{ActivationID: "act-x", Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "card declined", Code: "CARD_DECLINED", Retryable: &no}}
	failing := invokeBundle(t, `export default function() { cs.invoke("billing/charge@prod"); }`)
	out = h.run(t.Context(), t, jobFor("acme", failing, 64, 10*time.Second))
	if out.Status != "error" || out.Error.Code != "CARD_DECLINED" || out.Error.Retryable == nil || *out.Error.Retryable {
		t.Fatalf("a caller of a function that chose to fail = %s %+v", out.Status, out.Error)
	}
	invoker.err = cserrors.New(cserrors.CSInvokeDepthExceeded, "too deep")
	catching := invokeBundle(t, `export default function() {
  try { cs.invoke("billing/charge@prod"); } catch (e) { return String(e.message); }
}`)
	out = h.run(t.Context(), t, jobFor("acme", catching, 64, 10*time.Second))
	if out.Status != "success" || !strings.Contains(out.Result.Body, string(cserrors.CSInvokeDepthExceeded)) {
		t.Fatalf("a refused call = %s %+v %+v", out.Status, out.Result, out.Error)
	}
}

// Whoever waited for a function that called another went away: the call the
// invoker serves for it ends too, and the function is stopped.
func TestCancelingACallerEndsItsCall(t *testing.T) {
	invoker := &waitingInvoker{block: true, ended: make(chan error, 1)}
	h := newHarness(t, func(c *Config) { c.Invoker = invoker })
	raw := invokeBundle(t, `export default function() { return cs.invoke("billing/charge@prod"); }`)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(200*time.Millisecond, cancel)
	started := time.Now()
	out := h.run(ctx, t, jobFor("acme", raw, 64, 30*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "Canceled" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	select {
	case err := <-invoker.ended:
		if err == nil {
			t.Fatal("the call ended without its context")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call the invoker served did not end")
	}
	if elapsed := time.Since(started); elapsed > 200*time.Millisecond+cancelGrace+time.Second {
		t.Fatalf("the caller ran for %v after a cancellation at 200 ms", elapsed)
	}
}

// A pool without an invoker refuses the call, with a code the function sees.
func TestAPoolWithoutAnInvokerRefusesTheCall(t *testing.T) {
	h := newHarness(t)
	raw := invokeBundle(t, `export default function() {
  try { cs.invoke("billing/charge@prod"); } catch (e) { return String(e.message); }
}`)
	out := h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second))
	if out.Status != "success" || !strings.Contains(out.Result.Body, string(cserrors.CSInvokerUnavailable)) {
		t.Fatalf("outcome = %s %+v %+v", out.Status, out.Result, out.Error)
	}
}
