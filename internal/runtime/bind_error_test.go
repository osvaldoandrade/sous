package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// runFunction runs src as the function.js of a cs-js function with the
// manifest of baseManifest, as r would for an API call.
func runFunction(t *testing.T, r *Runner, src string) ExecutionOutput {
	t.Helper()
	if r == nil {
		r = NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	}
	manifest := baseManifest()
	manifest.Limits.TimeoutMS = 2000
	return r.Execute(t.Context(), buildBundle(t, manifest, src), invocationReq("api", map[string]any{}, time.Now().Add(2*time.Second)))
}

// answer is what a function that ran to the end answered, as JSON.
func answer(t *testing.T, out ExecutionOutput) map[string]any {
	t.Helper()
	if out.Status != "success" || out.Result == nil {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatalf("the body %q is not JSON: %v", out.Result.Body, err)
	}
	return got
}

// A function fails with a code of its own by throwing a CsError, the global
// or cs.CsError, from a function or an async one; the invocation fails as an
// Exception that keeps the code and the word on retrying.
func TestAFunctionFailsWithACsError(t *testing.T) {
	no, yes := false, true
	cases := map[string]struct {
		js        string
		code      string
		retryable *bool
	}{
		"thrown":                 {`export default function() { throw new CsError("ORDER_MISSING", "no such order", { retryable: false }) }`, "ORDER_MISSING", &no},
		"rejected":               {`export default async function() { throw new CsError("UPSTREAM_DOWN", "try later", { retryable: true }) }`, "UPSTREAM_DOWN", &yes},
		"without a word":         {`export default function() { throw new CsError("CARD_DECLINED", "declined") }`, "CARD_DECLINED", nil},
		"from cs":                {`export default function() { throw new cs.CsError("payment.declined", "declined", { retryable: false }) }`, "payment.declined", &no},
		"called without new":     {`export default function() { throw CsError("E-42", "no new") }`, "E-42", nil},
		"of a subclass":          {`class OrderMissing extends CsError { constructor(id) { super("ORDER_MISSING", "no order " + id, { retryable: false }); this.id = id } }; export default function() { throw new OrderMissing(7) }`, "ORDER_MISSING", &no},
		"rethrown":               {`export default function() { try { throw new CsError("A_CODE", "first") } catch (e) { throw e } }`, "A_CODE", nil},
		"rejected after a wait":  {`export default async function() { await null; throw new CsError("LATE", "late", { retryable: true }) }`, "LATE", &yes},
		"with a retryable null":  {`export default function() { throw new CsError("NULL_WORD", "x", { retryable: null }) }`, "NULL_WORD", nil},
		"with a cause":           {`export default function() { throw new CsError("WRAPPED", "wrapped", { cause: new Error("inner") }) }`, "WRAPPED", nil},
		"with options not given": {`export default function() { throw new CsError("PLAIN", "plain", undefined) }`, "PLAIN", nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			out := runFunction(t, nil, tc.js)
			e := out.Error
			if out.Status != "error" || e == nil || e.Type != ErrorTypeException || out.ResolvedCode != cserrors.CSRuntimeException || e.Code != tc.code {
				t.Fatalf("outcome = %s %+v (%s), want an Exception with the code %s", out.Status, e, out.ResolvedCode, tc.code)
			}
			if (e.Retryable == nil) != (tc.retryable == nil) || e.Retryable != nil && *e.Retryable != *tc.retryable {
				t.Fatalf("retryable = %v, want %v", e.Retryable, tc.retryable)
			}
			if !strings.Contains(e.Message, "CsError") && !strings.Contains(e.Message, "OrderMissing") {
				t.Fatalf("message = %q", e.Message)
			}
		})
	}
}

// A CsError is an Error: its name, message, code and stack read as they do
// in other JavaScript runtimes, and its code and word on retrying cannot be
// changed once it is made.
func TestACsErrorIsAnError(t *testing.T) {
	got := answer(t, runFunction(t, nil, `
class OrderMissing extends CsError {}
export default function() {
  const e = new CsError("ORDER_MISSING", "no such order", { retryable: false, cause: "why" })
  const plain = new CsError("PLAIN")
  const sub = new OrderMissing("SUB_CODE", "sub")
  let assigned = "kept"
  try { e.code = "OTHER" } catch (x) { assigned = x.name }
  return {
    isError: e instanceof Error, isCsError: e instanceof CsError, same: cs.CsError === CsError,
    name: e.name, message: e.message, code: e.code, retryable: e.retryable, cause: e.cause,
    text: String(e), stack: e.stack.startsWith("CsError: no such order\n") && e.stack.includes("at __cs_default"), keys: Object.keys(e),
    plainRetryable: "retryable" in plain, plainMessage: plain.message,
    sub: [sub instanceof OrderMissing, sub instanceof CsError, sub.code, Object.getPrototypeOf(sub) === OrderMissing.prototype],
    codeAfter: e.code, assigned,
    proto: Object.getPrototypeOf(CsError.prototype) === Error.prototype && Object.getPrototypeOf(CsError) === Error,
    ctorName: CsError.name, protoKept: (() => { CsError.prototype = {}; return Object.getPrototypeOf(new CsError("X")) !== Object.prototype })(),
  }
}`))
	want := map[string]any{
		"isError": true, "isCsError": true, "same": true,
		"name": "CsError", "message": "no such order", "code": "ORDER_MISSING", "retryable": false, "cause": "why",
		"text": "CsError: no such order", "stack": true, "keys": []any{"code", "retryable"},
		"plainRetryable": false, "plainMessage": "",
		"sub":       []any{true, true, "SUB_CODE", true},
		"codeAfter": "ORDER_MISSING", "assigned": "kept",
		"proto": true, "ctorName": "CsError", "protoKept": true,
	}
	for k, v := range want {
		if raw, _ := json.Marshal(got[k]); string(raw) != mustJSON(t, v) {
			t.Errorf("%s = %s, want %s", k, raw, mustJSON(t, v))
		}
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// A CsError with a code a function may not choose, or with a word on
// retrying that is not a boolean, is not made: the constructor throws a
// CsError of the platform, CS_VALIDATION_FAILED, which fails the invocation
// without a code of the function's.
func TestACsErrorRefusesWhatItCannotCarry(t *testing.T) {
	cases := map[string]string{
		"a code of the platform": `new CsError("CS_RUNTIME_TIMEOUT", "mine")`,
		"a lower-case cs code":   `new CsError("cs_mine", "mine")`,
		"an empty code":          `new CsError("", "empty")`,
		"no code":                `new CsError()`,
		"a number":               `new CsError(42, "a number")`,
		"a code with a space":    `new CsError("TWO WORDS", "x")`,
		"a long code":            `new CsError("` + strings.Repeat("A", 65) + `", "x")`,
		"a retryable string":     `new CsError("CODE", "x", { retryable: "no" })`,
		"a retryable number":     `new CsError("CODE", "x", { retryable: 0 })`,
	}
	for name, made := range cases {
		t.Run(name, func(t *testing.T) {
			got := answer(t, runFunction(t, nil, `export default function() {
  try { `+made+`; return { made: true } } catch (e) {
    return { isCsError: e instanceof CsError, code: e.code, retryable: e.retryable, message: e.message }
  }
}`))
			if got["isCsError"] != true || got["code"] != string(cserrors.CSValidationFailed) || got["retryable"] != false ||
				!strings.HasPrefix(got["message"].(string), "CS_VALIDATION_FAILED: ") {
				t.Fatalf("got %v", got)
			}
			out := runFunction(t, nil, `export default function() { throw `+made+` }`)
			if out.Status != "error" || out.Error == nil || out.Error.Type != ErrorTypeException || out.Error.Code != "" || out.Error.Retryable != nil {
				t.Fatalf("uncaught: %s %+v", out.Status, out.Error)
			}
		})
	}
}

// failingKV fails every call with err.
type failingKV struct {
	MemoryKV
	err error
}

func (k *failingKV) Get(context.Context, string, string) (string, error) { return "", k.err }

func (k *failingKV) Incr(context.Context, string, string, int64, int) (int64, error) {
	return 0, k.err
}

// A host call that fails throws a CsError with the code of the platform,
// whether calling again may succeed as the contract says of the code, and
// the message "CODE: what happened". A service that fails without a code
// fails the call with the code of the call's failure.
func TestAHostCallThatFailsThrowsACsError(t *testing.T) {
	cases := map[string]struct {
		kv        KVProvider
		call      string
		code      cserrors.Code
		retryable bool
		message   string
	}{
		"a key the manifest does not grant": {nil, `cs.kv.get("other:key")`, cserrors.CSRuntimeCapDenied, false, "CS_RUNTIME_CAPABILITY_DENIED: "},
		"a topic of the platform":           {nil, `cs.codeq.publish("cs.invoke", {})`, cserrors.CSRuntimeCapDenied, false, "CS_RUNTIME_CAPABILITY_DENIED: codeq topic is reserved"},
		"an argument the call cannot take":  {nil, `cs.kv.incr("ctr:n", 1.5)`, cserrors.CSValidationFailed, false, "CS_VALIDATION_FAILED: cs.kv.incr adds a whole number"},
		"a storage that cannot be reached":  {&failingKV{err: cserrors.New(cserrors.CSStorageUnavailable, "the storage does not answer")}, `cs.kv.get("ctr:key")`, cserrors.CSStorageUnavailable, true, "CS_STORAGE_UNAVAILABLE: the storage does not answer"},
		"a key that kept changing":          {&failingKV{err: cserrors.New(cserrors.CSStorageCASFailed, "the key kept changing")}, `cs.kv.incr("ctr:n")`, cserrors.CSStorageCASFailed, true, "CS_STORAGE_CAS_FAILED: the key kept changing"},
		"an error without a code":           {&failingKV{err: errors.New("the driver broke")}, `cs.kv.get("ctr:key")`, cserrors.CSStorageReadFailed, true, "CS_STORAGE_READ_FAILED: cs.kv.get: the driver broke"},
		"a heartbeat outside Cadence":       {nil, `cs.cadence.heartbeat({})`, cserrors.CSRuntimeCapDenied, false, "CS_RUNTIME_CAPABILITY_DENIED: cadence heartbeat only"},
		"a workflow call":                   {nil, `cs.cadence.scheduleActivity("A", {})`, cserrors.CSRuntimeCapDenied, false, "CS_RUNTIME_CAPABILITY_DENIED: cs.cadence.scheduleActivity"},
		"a host the manifest does not list": {nil, `cs.http.fetch("http://not-allowed.example/")`, cserrors.CSRuntimeCapDenied, false, "CS_RUNTIME_CAPABILITY_DENIED: http host not allowed"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			manifest := baseManifest()
			manifest.Capabilities.KV.Ops = domain.KVOps
			kv := tc.kv
			if kv == nil {
				kv = NewMemoryKV()
			}
			r := NewRunner(kv, NopCodeQ{}, 0, 0, 0)
			out := r.Execute(t.Context(), buildBundle(t, manifest, `export default function() {
  try { `+tc.call+`; return { failed: false } } catch (e) {
    return { isCsError: e instanceof CsError, isError: e instanceof Error, name: e.name, code: e.code, retryable: e.retryable, message: e.message, text: String(e), keys: Object.keys(e) }
  }
}`), invocationReq("api", map[string]any{}, time.Now().Add(2*time.Second)))
			got := answer(t, out)
			if got["isCsError"] != true || got["isError"] != true || got["name"] != "CsError" || got["code"] != string(tc.code) || got["retryable"] != tc.retryable {
				t.Fatalf("got %v", got)
			}
			if msg, _ := got["message"].(string); !strings.HasPrefix(msg, tc.message) || got["text"] != "CsError: "+msg {
				t.Fatalf("message = %q, text = %q, want %q...", msg, got["text"], tc.message)
			}
			if keys := mustJSON(t, got["keys"]); keys != `["code","retryable"]` {
				t.Fatalf("keys = %s", keys)
			}
		})
	}
}

// The cancellation of a Cadence activity reaches the function as a CsError
// too, with its code; the function that throws it again still ends canceled.
func TestTheCancellationOfAnActivityIsACsError(t *testing.T) {
	out := runHeartbeats(t, &recordingCadence{cancel: true}, `
export default function() {
  try { cs.cadence.heartbeat({}) } catch (e) {
    if (e instanceof CsError && e.code === "CS_CADENCE_CANCELED" && e.retryable === false && e.message.startsWith("CS_CADENCE_CANCELED: ")) throw e
    return { statusCode: 200, body: "not a CsError: " + e.message }
  }
  return { statusCode: 200, body: "not canceled" }
}`)
	if out.Status != "error" || out.Error == nil || out.Error.Type != ErrorTypeActivityCanceled || out.Error.Code != "" {
		t.Fatalf("out = %+v, %+v", out, out.Error)
	}
}

// A host error the function lets through, or throws again, fails the
// invocation as it did before it was a CsError: classified by its code, and
// without a code of the function's.
func TestAHostCsErrorKeepsItsClass(t *testing.T) {
	denyAll := denyEverything(t)
	for name, js := range map[string]string{
		"let through":          `export default function() { cs.http.fetch("http://example.com/") }`,
		"thrown again":         `export default function() { try { cs.http.fetch("http://example.com/") } catch (e) { throw e } }`,
		"rejected":             `export default async function() { try { cs.http.fetch("http://example.com/") } catch (e) { throw e } }`,
		"rejected after await": `export default async function() { await null; cs.http.fetch("http://example.com/") }`,
	} {
		t.Run(name, func(t *testing.T) {
			r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
			ctx := WithEgressMatcher(t.Context(), denyAll)
			out := r.Execute(ctx, buildBundle(t, baseManifest(), js), invocationReq("api", map[string]any{}, time.Now().Add(2*time.Second)))
			if out.Status != "error" || out.Error == nil || out.Error.Type != ErrorTypeEgressDenied || out.ResolvedCode != cserrors.CSEgressDenied || out.Error.Code != "" || out.Error.Retryable != nil {
				t.Fatalf("outcome = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
			}
		})
	}
}

// denyEverything is an egress policy that refuses every host.
func denyEverything(t *testing.T) *egress.Matcher {
	t.Helper()
	m, err := egress.Compile(egress.Policy{DefaultDeny: true})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// The codes a host call fails with are those of the contract, each with
// whether calling again may succeed; an error without a code is CS_INTERNAL.
func TestTheCodeOfAHostError(t *testing.T) {
	codes := HostCallErrorCodes()
	for _, tc := range []struct {
		err       error
		code      cserrors.Code
		retryable bool
	}{
		{cserrors.New(cserrors.CSStorageCASFailed, "x"), cserrors.CSStorageCASFailed, true},
		{cserrors.Wrap(cserrors.CSEgressDenied, "x", errors.New("y")), cserrors.CSEgressDenied, false},
		{errActivityCanceled, cserrors.CSCadenceCanceled, false},
		{errors.New("plain"), cserrors.CSInternal, true},
	} {
		code := HostErrorCode(tc.err)
		if retryable, listed := codes[code]; code != tc.code || !listed || retryable != tc.retryable {
			t.Errorf("%v: code %s, listed %v, retryable %v", tc.err, code, listed, retryable)
		}
	}
	codes[cserrors.CSStorageCASFailed] = false
	if !HostCallErrorCodes()[cserrors.CSStorageCASFailed] {
		t.Fatal("HostCallErrorCodes returned a map it keeps")
	}
}
