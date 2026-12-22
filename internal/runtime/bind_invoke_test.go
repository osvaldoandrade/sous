package runtime

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// invokingManifest is the manifest of a cs-js function that may call notify
// and billing/charge.
func invokingManifest() domain.Manifest {
	return domain.Manifest{
		Schema: "cs.function.script.v1", Runtime: "cs-js", Entry: "function.js", Handler: "default",
		Limits: domain.ManifestLimits{TimeoutMS: 3000, MemoryMB: 64, MaxConcurrency: 1},
		Capabilities: domain.ManifestCapabilities{
			KV: domain.ManifestKVCaps{Prefixes: []string{}, Ops: []string{}}, CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{}},
			HTTP:   domain.ManifestHTTPCaps{AllowHosts: []string{}, TimeoutMS: 1000},
			Invoke: &domain.ManifestInvokeCaps{Functions: []string{"notify", "billing/charge"}},
		},
	}
}

// runCalling runs a cs-js function whose calls of cs.invoke invoker serves.
func runCalling(t *testing.T, invoker FunctionInvoker, script string) ExecutionOutput {
	t.Helper()
	r := New(Wiring{Invoker: invoker}, nil)
	return r.Execute(t.Context(), buildBundle(t, invokingManifest(), script), invocationReq("api", map[string]any{}, time.Now().Add(2*time.Second)))
}

// A cs-js function calls another with cs.invoke and reads what it answered:
// its status and headers, its body as text and as JSON, and the activation
// that ran it.
func TestCsInvokeAnswersWhatTheCalledFunctionAnswered(t *testing.T) {
	invoker := &fakeInvoker{result: answered(&domain.FunctionResponse{StatusCode: 202, Headers: map[string]string{"content-type": "application/json"}, Body: `{"total":42}`})}
	out := runCalling(t, invoker, `export default function (event, ctx) {
  const res = cs.invoke("billing/charge@prod", { amount: 7 }, { timeoutMs: 800 });
  return { statusCode: 200, body: JSON.stringify({
    status: res.statusCode, type: res.headers["content-type"], text: res.text(), total: res.json().total,
    activation: res.activationId, keys: Object.keys(res).sort(),
  }) };
}`)
	if out.Status != "success" {
		t.Fatalf("%s: %+v", out.Status, out.Error)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"status": float64(202), "type": "application/json", "text": `{"total":42}`, "total": float64(42), "activation": "act-callee",
		// json and text are not fields: the answer encodes as it is.
		"keys": []any{"activationId", "body", "headers", "isBase64Encoded", "statusCode"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the function saw %v, want %v", got, want)
	}
	if call := invoker.calls[0]; call.Namespace != "billing" || call.Ref.Alias != "prod" || call.TimeoutMS != 800 || !reflect.DeepEqual(call.Event, map[string]any{"amount": float64(7)}) {
		t.Fatalf("the call = %+v", call)
	}
}

// A function that answers what it called answers what that function
// answered.
func TestCsInvokeAnswerPassesThrough(t *testing.T) {
	invoker := &fakeInvoker{result: answered(&domain.FunctionResponse{StatusCode: 404, Headers: map[string]string{"x-from": "notify"}, Body: "nope"})}
	out := runCalling(t, invoker, `export default function () { return cs.invoke("notify"); }`)
	if out.Status != "success" || out.Result.StatusCode != http.StatusNotFound || out.Result.Body != "nope" || out.Result.Headers["x-from"] != "notify" {
		t.Fatalf("%s: %+v %+v", out.Status, out.Result, out.Error)
	}
}

// A call that fails throws an error the function may catch; one it lets
// through fails it with the code of the called function's failure.
func TestCsInvokeThrowsTheFailure(t *testing.T) {
	no := false
	invoker := &fakeInvoker{result: domain.InvocationResult{ActivationID: "act-x", Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "card declined", Code: "CARD_DECLINED", Retryable: &no}}}
	caught := runCalling(t, invoker, `export default function () {
  try { cs.invoke("billing/charge"); } catch (e) { return { statusCode: 200, body: String(e.message) }; }
}`)
	if caught.Status != "success" || !strings.Contains(caught.Result.Body, string(cserrors.CSInvokeFailed)) || !strings.Contains(caught.Result.Body, "card declined") {
		t.Fatalf("caught: %s %+v %+v", caught.Status, caught.Result, caught.Error)
	}
	uncaught := runCalling(t, invoker, `export default function () { cs.invoke("billing/charge"); }`)
	if uncaught.Status != "error" || uncaught.Error.Type != ErrorTypeException || uncaught.Error.Code != "CARD_DECLINED" || uncaught.Error.Retryable == nil || *uncaught.Error.Retryable {
		t.Fatalf("uncaught: %s %+v", uncaught.Status, uncaught.Error)
	}
	refused := runCalling(t, invoker, `export default function () {
  try { cs.invoke("unlisted"); } catch (e) { return { statusCode: 200, body: String(e.message) }; }
}`)
	if !strings.Contains(refused.Result.Body, string(cserrors.CSRuntimeCapDenied)) || invoker.count() != 2 {
		t.Fatalf("a call the manifest does not list: %+v after %d calls", refused.Result, invoker.count())
	}
	notText := runCalling(t, invoker, `export default function () {
  try { cs.invoke(42); } catch (e) { return { statusCode: 200, body: String(e.message) }; }
}`)
	if !strings.Contains(notText.Result.Body, string(cserrors.CSValidationFailed)) {
		t.Fatalf("a ref that is not a string: %+v", notText.Result)
	}
}
