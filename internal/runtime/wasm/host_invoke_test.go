package wasm

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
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

// charging lets a manifest call billing/charge.
func charging() *domain.ManifestInvokeCaps {
	return &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}}
}

// invokeRunner is a runner whose calls of cs_invoke go to invoker, and whose
// result holds the memory of a guest.
func invokeRunner(invoker rt.FunctionInvoker) *Runner {
	return New(rt.Wiring{Invoker: invoker, MaxResultBytes: 4 << 20})
}

// A module calls a function the manifest lists with cs_invoke: StatusOK, and
// what the function answered, as JSON, in the buffer at out.
func TestCsInvokeAnswersAsJSON(t *testing.T) {
	invoker := &callsInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "success", Result: &domain.FunctionResponse{
		StatusCode: 201, Headers: map[string]string{"x-made": "1"}, Body: "made",
	}}}
	g := newGuest()
	res := g.buffer(8)
	g.call("cs_invoke", append(g.text(`{"ref":"billing/charge@prod","event":{"amount":7},"timeoutMs":900}`), at(res))...)
	manifest := defaultManifest()
	manifest.Capabilities.Invoke = charging()
	out, mem := g.run(t.Context(), t, invokeRunner(invoker), manifest)
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	if got := mem.returned(0); got != int64(StatusOK) {
		t.Fatalf("cs_invoke returned %d", got)
	}
	raw, _ := mem.buf(t, res)
	var answered rt.InvokeResponse
	if err := json.Unmarshal([]byte(raw), &answered); err != nil {
		t.Fatalf("%q: %v", raw, err)
	}
	want := rt.InvokeResponse{ActivationID: "act-callee", StatusCode: http.StatusCreated, Headers: map[string]string{"x-made": "1"}, Body: "made"}
	if !reflect.DeepEqual(answered, want) {
		t.Errorf("cs_invoke answered %+v, want %+v", answered, want)
	}
	call := domain.FunctionCall{Namespace: "billing", Ref: domain.Ref{Function: "charge", Alias: "prod"}, Event: map[string]any{"amount": float64(7)}, TimeoutMS: 900}
	if len(invoker.calls) != 1 || !reflect.DeepEqual(invoker.calls[0], call) {
		t.Fatalf("the calls = %+v, want %+v", invoker.calls, call)
	}
}

// What cs_invoke answered is an HTTP response by the response rule, so a
// module may answer it as its own.
func TestAModuleMayAnswerWhatCsInvokeAnswered(t *testing.T) {
	invoker := &callsInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "success", Result: &domain.FunctionResponse{
		StatusCode: 201, Headers: map[string]string{"x-made": "1"}, Body: "made",
	}}}
	g := newGuest()
	res := g.buffer(8)
	g.call("cs_invoke", append(g.text(`{"ref":"billing/charge@prod"}`), at(res))...)
	m := g.mod
	m.Handle = append(m.Handle, answerBuffer(res)...)
	manifest := defaultManifest()
	manifest.Capabilities.Invoke = charging()
	out := invokeRunner(invoker).Execute(t.Context(), buildWasmBundle(t, m.Build(), manifest), invocation(2*time.Second))
	if out.Status != "success" || out.Result.StatusCode != http.StatusCreated || out.Result.Body != "made" || out.Result.Headers["x-made"] != "1" {
		t.Fatalf("%s: %+v %+v", out.Status, out.Result, out.Error)
	}
}

// answerBuffer is the body that ends handle answering the bytes the buffer
// descriptor at addr describes.
func answerBuffer(addr int32) []byte {
	load := []byte{0x28, 0x02, 0x00, 0xad} // i32.load; i64.extend_i32_u
	body := append(wasmmod.I32Const(addr), load...)
	body = append(body, wasmmod.I64Const(32)...)
	body = append(body, 0x86) // i64.shl
	body = append(body, wasmmod.I32Const(addr+4)...)
	body = append(body, load...)
	return append(body, 0x84) // i64.or
}

// A call of cs_invoke that is refused or fails returns a status, leaves its
// buffer {0, 0} and its failure for cs_last_error, as every host call does.
// A called function that failed with a code it chose makes the failure
// CS_INVOKE_FAILED, retryable as the contract says of the code, as in
// cs-js, which carries that failure, with its own word on retrying, as
// functionError, in the shape cs_fail takes.
func TestAFailedCsInvokeSaysWhyThroughCsLastError(t *testing.T) {
	yes, no := true, false
	failedWith := func(e domain.InvocationError) *callsInvoker {
		return &callsInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "error", Error: &e}}
	}
	declined := &rt.FunctionError{Code: "CARD_DECLINED", Message: "the card was declined", Retryable: &no}
	busy := &rt.FunctionError{Code: "BUSY", Message: "try later", Retryable: &yes}
	for _, tc := range []struct {
		name      string
		invoker   rt.FunctionInvoker
		caps      *domain.ManifestInvokeCaps
		request   string
		status    int32
		code      cserrors.Code
		retryable bool
		chosen    *rt.FunctionError
		calls     int
	}{
		{"a function the manifest does not list", &callsInvoker{}, nil, `{"ref":"billing/charge@prod"}`, StatusErrCapDenied, cserrors.CSRuntimeCapDenied, false, nil, 0},
		{"a call that is not JSON", &callsInvoker{}, charging(), `{`, StatusErrInvalidArg, cserrors.CSValidationFailed, false, nil, 0},
		{"a call the invoker refused", &callsInvoker{err: cserrors.New(cserrors.CSInvokeDepthExceeded, "too deep")}, charging(), `{"ref":"billing/charge@prod"}`, StatusErrHostFailure, cserrors.CSInvokeDepthExceeded, false, nil, 1},
		{"a function that threw", failedWith(domain.InvocationError{Type: "Exception", Message: "boom"}), charging(), `{"ref":"billing/charge@prod"}`, StatusErrHostFailure, cserrors.CSInvokeFailed, false, nil, 1},
		{"a function that failed with a code it chose", failedWith(domain.InvocationError{Type: "Exception", Message: declined.Message, Code: declined.Code, Retryable: &no}), charging(), `{"ref":"billing/charge@prod"}`, StatusErrHostFailure, cserrors.CSInvokeFailed, false, declined, 1},
		{"a function that failed and may succeed again", failedWith(domain.InvocationError{Type: "Exception", Message: busy.Message, Code: busy.Code, Retryable: &yes}), charging(), `{"ref":"billing/charge@prod"}`, StatusErrHostFailure, cserrors.CSInvokeFailed, false, busy, 1},
		{"no invoker", nil, charging(), `{"ref":"billing/charge@prod"}`, StatusErrHostFailure, cserrors.CSInvokerUnavailable, true, nil, 0},
		{"an invoker that failed without a code", &callsInvoker{err: errors.New("the pipe broke")}, charging(), `{"ref":"billing/charge@prod"}`, StatusErrHostFailure, cserrors.CSInvokerUnavailable, true, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGuest()
			res, last := g.buffer(8), g.buffer(8)
			g.call("cs_invoke", append(g.text(tc.request), at(res))...)
			g.call("cs_last_error", at(last))
			manifest := defaultManifest()
			manifest.Capabilities.Invoke = tc.caps
			out, mem := g.run(t.Context(), t, invokeRunner(tc.invoker), manifest)
			if mem == nil {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
			if got := mem.returned(0); got != int64(tc.status) {
				t.Errorf("cs_invoke returned %d, want %d", got, tc.status)
			}
			if _, empty := mem.buf(t, res); !empty {
				t.Error("a failed call answered bytes")
			}
			raw, _ := mem.buf(t, last)
			var failure struct {
				lastError
				FunctionError *rt.FunctionError `json:"functionError"`
			}
			if err := json.Unmarshal([]byte(raw), &failure); err != nil {
				t.Fatalf("cs_last_error answered %q: %v", raw, err)
			}
			if failure.Code != string(tc.code) || failure.Retryable == nil || *failure.Retryable != tc.retryable || !reflect.DeepEqual(failure.FunctionError, tc.chosen) {
				t.Errorf("cs_last_error answered %s, want %s, retryable %t, functionError %+v", raw, tc.code, tc.retryable, tc.chosen)
			}
			if invoker, ok := tc.invoker.(*callsInvoker); ok && len(invoker.calls) != tc.calls {
				t.Errorf("the invoker was asked %d times, want %d", len(invoker.calls), tc.calls)
			}
		})
	}
}

// The packed cs_invoke of before is gone: a module that imports it with that
// type does not instantiate.
func TestThePackedCsInvokeIsGone(t *testing.T) {
	g := newGuest()
	g.mod.Imports = append(g.mod.Imports, wasmmod.Import{Name: "cs_invoke", Params: []wasmmod.ValueType{wasmmod.I32, wasmmod.I32}, Results: []wasmmod.ValueType{wasmmod.I64}})
	manifest := defaultManifest()
	manifest.Capabilities.Invoke = charging()
	out := invokeRunner(&callsInvoker{}).Execute(t.Context(), buildWasmBundle(t, g.build(), manifest), invocation(2*time.Second))
	if out.Status != "error" || out.Error == nil || !strings.Contains(out.Error.Message, "cs_invoke") {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
}
