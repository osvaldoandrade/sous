package wasm

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// callsInvoker is a FunctionInvoker that records the calls it is asked for
// and answers result, or err.
type callsInvoker struct {
	mu     sync.Mutex
	calls  []domain.FunctionCall
	result domain.InvocationResult
	err    error
}

func (c *callsInvoker) InvokeFunction(_ context.Context, _ domain.InvocationRequest, call domain.FunctionCall) (domain.InvocationResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, call)
	return c.result, c.err
}

// buildInvokeModule returns a module whose handle calls cs_invoke with
// requestJSON and answers what the call answered, as it is.
func buildInvokeModule(requestJSON []byte) []byte {
	b := &wasmBuilder{}
	tAlloc := b.addType([]byte{valI32}, []byte{valI32})
	tHandle := b.addType([]byte{valI32, valI32}, []byte{valI64})
	invokeImp := b.addImport(hostName, exportInvoke, tHandle)
	b.dataBuf = requestJSON
	b.memMin = 1
	allocIdx := b.addFunc(tAlloc, allocBumpBody(4096))
	var body []byte
	body = append(body, opI32Const)
	body = append(body, sleb128i32(0)...)
	body = append(body, opI32Const)
	body = append(body, sleb128i32(int32(len(requestJSON)))...)
	body = append(body, opCall)
	body = append(body, uleb128(invokeImp)...)
	handleIdx := b.addFunc(tHandle, body)
	b.addExport("memory", exportMem, 0)
	b.addExport("cs_alloc", exportFunc, allocIdx)
	b.addExport("handle", exportFunc, handleIdx)
	return b.build()
}

func runInvokeModule(t *testing.T, invoker rt.FunctionInvoker, invoke *domain.ManifestInvokeCaps) rt.ExecutionOutput {
	t.Helper()
	request, _ := json.Marshal(map[string]any{"ref": "billing/charge@prod", "event": map[string]any{"amount": 7}, "timeoutMs": 900})
	manifest := defaultManifest()
	manifest.Capabilities.Invoke = invoke
	r := New(rt.Wiring{Invoker: invoker})
	return r.Execute(context.Background(), buildWasmBundle(t, buildInvokeModule(request), manifest), invocation(2*time.Second))
}

// A module calls a function the manifest lists with cs_invoke and gets what
// it answered as JSON: here the module answers it as its own response.
func TestCsInvokeAnswersAsJSON(t *testing.T) {
	invoker := &callsInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "success", Result: &domain.FunctionResponse{
		StatusCode: 201, Headers: map[string]string{"x-made": "1"}, Body: "made",
	}}}
	out := runInvokeModule(t, invoker, &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}})
	if out.Status != "success" || out.Result.StatusCode != http.StatusCreated || out.Result.Body != "made" || out.Result.Headers["x-made"] != "1" {
		t.Fatalf("%s: %+v %+v", out.Status, out.Result, out.Error)
	}
	want := domain.FunctionCall{Namespace: "billing", Ref: domain.Ref{Function: "charge", Alias: "prod"}, Event: map[string]any{"amount": float64(7)}, TimeoutMS: 900}
	if len(invoker.calls) != 1 || !reflect.DeepEqual(invoker.calls[0], want) {
		t.Fatalf("the calls = %+v, want %+v", invoker.calls, want)
	}
}

// A call that the manifest does not list, or that fails, answers 0.
func TestCsInvokeAnswersNothingWhenTheCallFails(t *testing.T) {
	for _, tc := range []struct {
		name    string
		invoker *callsInvoker
		invoke  *domain.ManifestInvokeCaps
		calls   int
	}{
		{"not listed", &callsInvoker{}, nil, 0},
		{"refused", &callsInvoker{err: cserrors.New(cserrors.CSInvokeDepthExceeded, "too deep")}, &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}}, 1},
		{"failed", &callsInvoker{result: domain.InvocationResult{Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "boom"}}}, &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}}, 1},
	} {
		out := runInvokeModule(t, tc.invoker, tc.invoke)
		if out.Status != "success" || out.Result.StatusCode != http.StatusOK || out.Result.Body != "" || len(tc.invoker.calls) != tc.calls {
			t.Errorf("%s: %s %+v %+v after %d calls", tc.name, out.Status, out.Result, out.Error, len(tc.invoker.calls))
		}
	}
}

// A call of cs_invoke that is refused or fails answers 0, and cs_last_error
// says why, as for every other host call.
func TestAFailedCsInvokeSaysWhyThroughCsLastError(t *testing.T) {
	failed := &callsInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "boom"}}}
	for _, tc := range []struct {
		name    string
		invoker rt.FunctionInvoker
		caps    *domain.ManifestInvokeCaps
		request string
		code    cserrors.Code
	}{
		{"a function the manifest does not list", failed, nil, `{"ref":"billing/charge@prod"}`, cserrors.CSRuntimeCapDenied},
		{"a request that is not JSON", failed, &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}}, `{`, cserrors.CSValidationFailed},
		{"a function that failed", failed, &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}}, `{"ref":"billing/charge@prod"}`, cserrors.CSInvokeFailed},
		{"no invoker", nil, &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}}, `{"ref":"billing/charge@prod"}`, cserrors.CSInvokerUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGuest()
			g.call("cs_invoke", g.text(tc.request)...)
			last := g.buffer(8)
			g.call("cs_last_error", at(last))
			manifest := defaultManifest()
			manifest.Capabilities.Invoke = tc.caps
			out, mem := g.run(t.Context(), t, New(rt.Wiring{Invoker: tc.invoker, MaxResultBytes: 4 << 20}), manifest)
			if mem == nil {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
			if mem.returned(0) != 0 || mem.returned(1) != int64(StatusOK) {
				t.Fatalf("cs_invoke returned %d, cs_last_error %d", mem.returned(0), mem.returned(1))
			}
			if failure := mem.lastError(t, last); failure.Code != string(tc.code) {
				t.Errorf("cs_last_error answered %+v, want %s", failure, tc.code)
			}
		})
	}
}
