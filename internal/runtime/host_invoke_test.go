package runtime

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// fakeInvoker is a FunctionInvoker that records what it is asked and answers
// what a test says.
type fakeInvoker struct {
	mu     sync.Mutex
	caller []domain.InvocationRequest
	calls  []domain.FunctionCall
	result domain.InvocationResult
	err    error
}

func (f *fakeInvoker) InvokeFunction(_ context.Context, caller domain.InvocationRequest, call domain.FunctionCall) (domain.InvocationResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.caller = append(f.caller, caller)
	f.calls = append(f.calls, call)
	return f.result, f.err
}

func (f *fakeInvoker) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// answered is the result of a called function that answered res.
func answered(res *domain.FunctionResponse) domain.InvocationResult {
	return domain.InvocationResult{ActivationID: "act-callee", RequestID: "req-callee", Status: "success", Result: res}
}

func invokeCaps(functions ...string) domain.ManifestCapabilities {
	return domain.ManifestCapabilities{Invoke: &domain.ManifestInvokeCaps{Functions: functions}}
}

// The host hands a call it allows to the invoker, with the invocation that
// makes it, the namespace and the ref it names and the event as JSON, and
// answers what the called function answered.
func TestTheHostInvokesWhatTheManifestLists(t *testing.T) {
	invoker := &fakeInvoker{result: answered(&domain.FunctionResponse{StatusCode: 201, Headers: map[string]string{"content-type": "application/json"}, Body: `{"ok":true}`})}
	h := testHost(t.Context(), invokeCaps("notify", "billing/charge"), Services{Invoker: invoker})
	resp, err := h.Invoke(t.Context(), InvokeRequest{Ref: "billing/charge@prod", Event: map[string]any{"amount": 7, "when": time.UnixMilli(0).UTC()}, TimeoutMS: 500})
	if err != nil {
		t.Fatal(err)
	}
	want := InvokeResponse{ActivationID: "act-callee", StatusCode: 201, Headers: map[string]string{"content-type": "application/json"}, Body: `{"ok":true}`}
	if !reflect.DeepEqual(resp, want) {
		t.Fatalf("Invoke = %+v, want %+v", resp, want)
	}
	if invoker.count() != 1 || invoker.caller[0].ActivationID != h.request.ActivationID {
		t.Fatalf("the invoker was asked %d times, for %+v", invoker.count(), invoker.caller)
	}
	// The event is what a caller of the API would send: JSON, decoded.
	call := invoker.calls[0]
	wantCall := domain.FunctionCall{Namespace: "billing", Ref: domain.Ref{Function: "charge", Alias: "prod"}, Event: map[string]any{"amount": float64(7), "when": "1970-01-01T00:00:00Z"}, TimeoutMS: 500}
	if !reflect.DeepEqual(call, wantCall) {
		t.Fatalf("the call = %+v, want %+v", call, wantCall)
	}
	// A function of the caller's own namespace, by version.
	if _, err := h.Invoke(t.Context(), InvokeRequest{Ref: "notify@3"}); err != nil {
		t.Fatal(err)
	}
	if got := invoker.calls[1]; got.Namespace != "ns1" || got.Ref != (domain.Ref{Function: "notify", Version: 3}) || got.Event != nil {
		t.Fatalf("the call = %+v", got)
	}
	// A called function that answered nothing answers an empty 200.
	invoker.result = answered(nil)
	if resp, err := h.Invoke(t.Context(), InvokeRequest{Ref: "notify"}); err != nil || resp.StatusCode != http.StatusOK || resp.Body != "" || resp.Headers == nil {
		t.Fatalf("Invoke of a function that answered nothing = %+v, %v", resp, err)
	}
}

// Nothing is called that the manifest does not list, or that the host cannot
// read, and the invoker is not asked.
func TestTheHostRefusesACallBeforeTheInvokerIsAsked(t *testing.T) {
	invoker := &fakeInvoker{result: answered(nil)}
	for _, tc := range []struct {
		name string
		caps domain.ManifestCapabilities
		req  InvokeRequest
		want cserrors.Code
	}{
		{"no capabilities.invoke", domain.ManifestCapabilities{}, InvokeRequest{Ref: "notify"}, cserrors.CSRuntimeCapDenied},
		{"another function", invokeCaps("notify"), InvokeRequest{Ref: "charge"}, cserrors.CSRuntimeCapDenied},
		{"the same name in another namespace", invokeCaps("notify"), InvokeRequest{Ref: "billing/notify"}, cserrors.CSRuntimeCapDenied},
		{"a ref that names nothing", invokeCaps("notify"), InvokeRequest{Ref: "notify@"}, cserrors.CSValidationFailed},
		{"a negative timeout", invokeCaps("notify"), InvokeRequest{Ref: "notify", TimeoutMS: -1}, cserrors.CSValidationFailed},
		{"an event that is not JSON", invokeCaps("notify"), InvokeRequest{Ref: "notify", Event: map[string]any{"f": func() {}}}, cserrors.CSValidationFailed},
		{"an event too large", invokeCaps("notify"), InvokeRequest{Ref: "notify", Event: strings.Repeat("x", MaxInvokeEventBytes)}, cserrors.CSValidationFailed},
	} {
		h := testHost(t.Context(), tc.caps, Services{Invoker: invoker})
		if _, err := h.Invoke(t.Context(), tc.req); code(err) != tc.want {
			t.Errorf("%s: %v, want %s", tc.name, err, tc.want)
		}
	}
	if invoker.count() != 0 {
		t.Fatalf("the invoker was asked %d times", invoker.count())
	}
	// A runtime without an invoker cannot call: it says so.
	h := testHost(t.Context(), invokeCaps("notify"), Services{})
	if _, err := h.Invoke(t.Context(), InvokeRequest{Ref: "notify"}); code(err) != cserrors.CSInvokerUnavailable {
		t.Fatalf("Invoke without an invoker = %v", err)
	}
}

// A call the invoker refuses fails with the invoker's error, as it is.
func TestTheHostPassesOnWhyTheInvokerRefused(t *testing.T) {
	refusal := cserrors.New(cserrors.CSInvokeDepthExceeded, "too deep")
	h := testHost(t.Context(), invokeCaps("notify"), Services{Invoker: &fakeInvoker{err: refusal}})
	if _, err := h.Invoke(t.Context(), InvokeRequest{Ref: "notify"}); !errors.Is(err, refusal) {
		t.Fatalf("Invoke = %v, want %v", err, refusal)
	}
}

// A called function that failed fails the call with CS_INVOKE_FAILED, and one
// that ran out of time with CS_RUNTIME_TIMEOUT. A failure the called
// function chose carries its code and its word on retrying, so that a caller
// that does not catch it fails the same way.
func TestTheHostFailsACallWhoseFunctionFailed(t *testing.T) {
	no := false
	for _, tc := range []struct {
		name      string
		result    domain.InvocationResult
		code      cserrors.Code
		chosen    string
		retryable *bool
	}{
		{"an exception", domain.InvocationResult{ActivationID: "act-x", Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "boom"}}, cserrors.CSInvokeFailed, "", nil},
		{"a failure it chose", domain.InvocationResult{ActivationID: "act-x", Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "card declined", Code: "CARD_DECLINED", Retryable: &no}}, cserrors.CSInvokeFailed, "CARD_DECLINED", &no},
		{"a timeout", domain.InvocationResult{ActivationID: "act-x", Status: "timeout", Error: &domain.InvocationError{Type: "Timeout", Message: "runtime timeout"}}, cserrors.CSRuntimeTimeout, "", nil},
	} {
		h := testHost(t.Context(), invokeCaps("notify"), Services{Invoker: &fakeInvoker{result: tc.result}})
		_, err := h.Invoke(t.Context(), InvokeRequest{Ref: "notify@prod"})
		if code(err) != tc.code || !strings.Contains(err.Error(), "ns1/notify@prod") || !strings.Contains(err.Error(), "act-x") {
			t.Errorf("%s: %v, want %s naming the function and its activation", tc.name, err, tc.code)
			continue
		}
		var out ExecutionOutput
		out.SetFailure(Classify(t.Context(), err), err.Error(), DefaultMaxErrorBytes)
		if out.Error.Type != ErrorTypeException || out.Error.Code != tc.chosen || !reflect.DeepEqual(out.Error.Retryable, tc.retryable) {
			t.Errorf("%s: the caller that lets it through fails with %+v", tc.name, out.Error)
		}
	}
}

// What a call answered reads as text, decoded from base64 when it is, and as
// JSON, null for no body.
func TestAnInvokeResponseReadsAsTextAndJSON(t *testing.T) {
	for _, tc := range []struct {
		resp InvokeResponse
		text string
		json any
	}{
		{InvokeResponse{Body: `{"n":1}`}, `{"n":1}`, map[string]any{"n": float64(1)}},
		{InvokeResponse{Body: "eyJuIjoxfQ==", IsBase64Encoded: true}, `{"n":1}`, map[string]any{"n": float64(1)}},
		{InvokeResponse{}, "", nil},
	} {
		text, err := tc.resp.Text()
		if err != nil || text != tc.text {
			t.Errorf("%+v: Text = %q, %v", tc.resp, text, err)
		}
		value, err := tc.resp.JSON()
		if err != nil || !reflect.DeepEqual(value, tc.json) {
			t.Errorf("%+v: JSON = %#v, %v", tc.resp, value, err)
		}
	}
	if _, err := (InvokeResponse{Body: "plain"}).JSON(); code(err) != cserrors.CSValidationFailed {
		t.Errorf("JSON of text = %v", err)
	}
	if _, err := (InvokeResponse{Body: "%%%", IsBase64Encoded: true}).Text(); code(err) != cserrors.CSValidationFailed {
		t.Errorf("Text of bad base64 = %v", err)
	}
}
