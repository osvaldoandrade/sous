package python

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// bridgeRunner is a runner of the tests over d's services: isolated where
// this system allows it, as an invoker runs by default, and with requests to
// loopback allowed, where the server of the tests listens. Zero caps are the
// defaults.
func bridgeRunner(d *doubles, maxLogBytes int) *Runner {
	return New(rt.Wiring{
		KV: d.kv, CodeQ: d.codeq, Cadence: d.cadence, Invoker: d.invoker, MaxLogBytes: maxLogBytes,
		AllowPrivateHosts: true, IsolatePython: isolation() == nil,
	})
}

// allOps is defaultManifest with every op on keys, and the functions of
// theCallees to call.
func allOps() domain.Manifest {
	m := defaultManifest()
	m.Capabilities.KV.Ops = domain.KVOps
	m.Capabilities.Invoke = &domain.ManifestInvokeCaps{Functions: []string{"total", "bytes", "empty", "declines"}}
	return m
}

// body decodes the JSON body of a successful outcome into v.
func body(t *testing.T, out rt.ExecutionOutput, v any) {
	t.Helper()
	if out.Status != "success" || out.Result == nil {
		t.Fatalf("outcome = %s %+v, logs %q", out.Status, out.Error, out.Logs)
	}
	if err := json.Unmarshal([]byte(out.Result.Body), v); err != nil {
		t.Fatalf("the body %q: %v", out.Result.Body, err)
	}
}

// The runtime calls handler(event, ctx) of function.py with the request,
// and what it returns is the response, by the rule of every runtime.
func TestAPythonHandlerAnswersWithWhatItReturns(t *testing.T) {
	skipIfNoPython3(t)
	src := `
def handler(event, ctx):
    return {"statusCode": 201, "headers": {"x-runtime": "cs-python"}, "body": "hello " + event["name"] + " of " + ctx["tenant"]}
`
	out := bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), defaultInvocation(5*time.Second))
	if out.Status != "success" || out.Result == nil || out.Result.StatusCode != http.StatusCreated ||
		out.Result.Body != "hello world of t_abc123" || out.Result.Headers["x-runtime"] != "cs-python" {
		t.Fatalf("outcome = %s %+v %+v, logs %q", out.Status, out.Result, out.Error, out.Logs)
	}
}

// The handler gets the event and the ctx every runtime gives a function.
func TestAPythonHandlerGetsTheEventAndTheCtx(t *testing.T) {
	skipIfNoPython3(t)
	src := `
def handler(event, ctx):
    return {"event": event, "ctx": ctx}
`
	req := defaultInvocation(5 * time.Second)
	req.Event = map[string]any{"list": []any{1, "two", nil}, "big": uint64(12345678901234567890)}
	out := bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), req)
	var got map[string]any
	body(t, out, &got)
	var want map[string]any
	raw, _ := rt.EncodeRequest(req)
	_ = json.Unmarshal(raw, &want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the handler got %v, want %v", got, want)
	}
}

// What a function prints, on standard output or standard error, is its log,
// in the order it wrote it, and never its answer.
func TestPrintingDoesNotChangeTheAnswer(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import sys
import cs
print("loading")
def handler(event, ctx):
    print("progress", 1)
    print('{"statusCode": 500, "body": "not the answer"}')
    sys.stderr.write("careful\n")
    print("partial", end="", flush=True)
    print(" line")
    cs.log.warn("from cs", {"n": 1})
    cs.log.error({"b": 2, "a": 1})
    sys.stdout.write("no newline at the end")
    return {"ok": True}
`
	out := bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), defaultInvocation(5*time.Second))
	if out.Status != "success" || out.Result == nil || out.Result.Body != `{"ok":true}` {
		t.Fatalf("outcome = %s %+v %+v, logs %q", out.Status, out.Result, out.Error, out.Logs)
	}
	want := []string{
		"[info] loading",
		"[info] progress 1",
		`[info] {"statusCode": 500, "body": "not the answer"}`,
		"[error] careful",
		"[info] partial line",
		`[warn] from cs {"n":1}`,
		`[error] {"a":1,"b":2}`,
		"[info] no newline at the end",
	}
	if !slices.Equal(out.Logs, want) {
		t.Fatalf("logs %q, want %q", out.Logs, want)
	}
}

// echoServer answers /echo with what it was sent, and its method and type in
// headers, and /slow after a while.
func echoServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow":
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
			return
		case "/echo":
			raw, _ := io.ReadAll(r.Body)
			w.Header().Set("X-Seen-Method", r.Method)
			w.Header().Set("X-Seen-Type", r.Header.Get("Content-Type"))
			w.Header().Set("X-Seen-N", r.Header.Get("X-N"))
			_, _ = w.Write(raw)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// A cs-python function makes every host call of the contract through the
// module cs, served by the host of its invocation.
func TestAPythonFunctionMakesEveryHostCall(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import cs
def handler(event, ctx):
    out = {}
    out["missing"] = cs.kv.get("ctr:a")
    cs.kv.set("ctr:a", {"s": "é", "n": [1, 2.5]}, ttl_seconds=60)
    out["stored"] = cs.kv.get("ctr:a")
    out["incr"] = [cs.kv.incr("ctr:n"), cs.kv.incr("ctr:n", 41), cs.kv.incr("ctr:n", by=-2, ttl_seconds=5)]
    out["lock"] = [cs.kv.set_if("ctr:lock", "me", if_absent=True, ttl_seconds=30), cs.kv.set_if("ctr:lock", "you", if_absent=True)]
    out["swap"] = [cs.kv.set_if("ctr:lock", "you", equals="me"), cs.kv.set_if("ctr:lock", "again", equals="me"), cs.kv.get("ctr:lock")]
    cs.kv.delete("ctr:a")
    out["deleted"] = cs.kv.get("ctr:a")
    cs.codeq.publish("jobs.made", {"id": 7})
    r = cs.http.fetch(event["url"] + "/echo", method="POST", headers={"x-n": 1}, json={"a": 1}, timeout_ms=1000)
    out["json"] = [r.status, r.headers["x-seen-method"], r.headers["x-seen-type"], r.headers["x-seen-n"], r.json(), r.text()]
    r = cs.http.fetch(event["url"] + "/echo", method="PUT", body=b"\x00\xff")
    out["bytes"] = list(r.body)
    r = cs.http.fetch(event["url"] + "/echo", method="PUT", body="café")
    out["text"] = [r.text(), r.headers["x-seen-method"]]
    out["env"] = [cs.env.get("TOKEN"), cs.env.get("MISSING"), cs.env.list()]
    cs.log.info("done")
    return out
`
	d := newDoubles(t)
	server := echoServer(t)
	req := defaultInvocation(10 * time.Second)
	req.Event = map[string]any{"url": server.URL}
	ctx := rt.WithEnv(t.Context(), map[string]string{"TOKEN": "s3cret-value", "API_KEY": "k"})
	out := bridgeRunner(d, 0).Execute(ctx, buildPyBundle(t, allOps(), src), req)
	var got map[string]any
	body(t, out, &got)
	want := map[string]any{
		"missing": nil,
		"stored":  map[string]any{"s": "é", "n": []any{1.0, 2.5}},
		"incr":    []any{1.0, 42.0, 40.0},
		"lock":    []any{true, false},
		"swap":    []any{true, false, "you"},
		"deleted": nil,
		"json":    []any{200.0, "POST", "application/json", "1", map[string]any{"a": 1.0}, `{"a":1}`},
		"bytes":   []any{0.0, 255.0},
		"text":    []any{"café", "PUT"},
		"env":     []any{"s3cret-value", nil, []any{"API_KEY", "TOKEN"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the function got\n %v\nwant\n %v", got, want)
	}
	if len(d.codeq.published) != 1 || d.codeq.published[0].topic != "jobs.made" || d.codeq.published[0].tenant != "t_abc123" {
		t.Fatalf("published %+v", d.codeq.published)
	}
	if !slices.Equal(out.Logs, []string{"[info] done"}) {
		t.Fatalf("logs %q", out.Logs)
	}
	// The secrets of the version are taken out of what the function returns
	// only when it logs them; here it answered one, which is its choice.
	if !strings.Contains(out.Result.Body, "s3cret-value") {
		t.Fatalf("body %s", out.Result.Body)
	}
}

// A Cadence activity in Python sends its heartbeats; one the workflow
// canceled ends the function as canceled, unless it catches the error.
func TestAPythonActivitySendsHeartbeats(t *testing.T) {
	skipIfNoPython3(t)
	d := newDoubles(t)
	req := defaultInvocation(5 * time.Second)
	req.Trigger = domain.Trigger{Type: "cadence", Source: map[string]any{}}
	req.CadenceTaskToken = []byte("token")
	src := `
import cs
def handler(event, ctx):
    cs.cadence.heartbeat({"step": 1})
    cs.cadence.heartbeat()
    return "beat"
`
	out := bridgeRunner(d, 0).Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), req)
	if out.Status != "success" || out.Result.Body != `"beat"` || len(d.cadence.details) != 2 || string(d.cadence.details[0]) != `{"step":1}` {
		t.Fatalf("outcome = %s %+v %+v, heartbeats %q", out.Status, out.Result, out.Error, d.cadence.details)
	}
	d.cadence.cancel = true
	out = bridgeRunner(d, 0).Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), req)
	if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeActivityCanceled || out.ResolvedCode != cserrors.CSCadenceCanceled {
		t.Fatalf("after the cancellation: %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
}

// How a cs-python function fails: a failure it chose keeps its code and its
// word on retrying; the error of a host call it lets through fails it as
// the error would; anything else it raises is an Exception with its
// traceback.
func TestTheErrorModelOfAPythonFunction(t *testing.T) {
	skipIfNoPython3(t)
	denyAll, err := egress.Compile(egress.Policy{DefaultDeny: true})
	if err != nil {
		t.Fatal(err)
	}
	no := false
	for name, tc := range map[string]struct {
		src       string
		egress    bool
		errType   string
		code      cserrors.Code
		chosen    string
		retryable *bool
		says      string
	}{
		"a failure it chose": {src: `
import cs
def handler(event, ctx):
    raise cs.CsError("CARD_DECLINED", "the card was declined", retryable=False)
`, errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, chosen: "CARD_DECLINED", retryable: &no, says: "the card was declined"},
		"a code it may not choose": {src: `
import cs
def handler(event, ctx):
    raise cs.CsError("CS_RUNTIME_TIMEOUT", "not mine to say")
`, errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, says: "invalid error code"},
		"a refused call it let through": {src: `
import cs
def handler(event, ctx):
    cs.kv.get("other:key")
`, errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, says: "cs.HostError: CS_RUNTIME_CAPABILITY_DENIED"},
		"a request the egress policy refused": {src: `
import cs
def handler(event, ctx):
    cs.http.fetch("http://127.0.0.1:9/x")
`, egress: true, errType: rt.ErrorTypeEgressDenied, code: cserrors.CSEgressDenied, says: "CS_EGRESS_DENIED"},
		"a refused request it caught and raised again": {src: `
import cs
def handler(event, ctx):
    try:
        cs.http.fetch("http://127.0.0.1:9/x")
    except cs.CsError:
        raise
`, egress: true, errType: rt.ErrorTypeEgressDenied, code: cserrors.CSEgressDenied, says: "CS_EGRESS_DENIED"},
		"an exception": {src: `
def handler(event, ctx):
    raise ValueError("bad input")
`, errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, says: "ValueError: bad input"},
		"an answer that is not JSON": {src: `
def handler(event, ctx):
    return {"statusCode": 200, "body": b"bytes"}
`, errType: rt.ErrorTypeInvalidResponse, code: cserrors.CSRuntimeException, says: "cannot be encoded as JSON"},
		"an answer that breaks the rule": {src: `
def handler(event, ctx):
    return {"statusCode": 700}
`, errType: rt.ErrorTypeInvalidResponse, code: cserrors.CSRuntimeException, says: "statusCode out of range"},
		"no handler": {src: `
import json
print(json.dumps({"statusCode": 200}))
`, errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, says: "function.py defines no handler"},
		"a script that reads its request from standard input": {src: `
import json, sys
req = json.load(sys.stdin)
print(json.dumps({"statusCode": 200, "body": req["event"]["name"]}))
`, errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, says: "handler(event, ctx)"},
		"an async handler": {src: `
async def handler(event, ctx):
    return {}
`, errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, says: "coroutine"},
		"a module that does not load": {src: `
import no_such_module
def handler(event, ctx):
    return {}
`, errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, says: "No module named 'no_such_module'"},
		"an exit without an answer": {src: `
import os
def handler(event, ctx):
    os._exit(0)
`, errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, says: "without an answer"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			if tc.egress {
				ctx = rt.WithEgressMatcher(ctx, denyAll)
			}
			bundle := buildPyBundle(t, defaultManifest(), tc.src)
			// A runner that keeps its interpreter fails each invocation as
			// one that does not, the second in the interpreter of the first
			// when it is kept.
			outs := append([]rt.ExecutionOutput{bridgeRunner(newDoubles(t), 0).Execute(ctx, bundle, defaultInvocation(5*time.Second))},
				keptOutcomes(t, ctx, keptRunner(t, newDoubles(t), 0), bundle, 5*time.Second)...)
			for _, out := range outs {
				e := out.Error
				if out.Status != "error" || e == nil || e.Type != tc.errType || out.ResolvedCode != tc.code || e.Code != tc.chosen ||
					!reflect.DeepEqual(e.Retryable, tc.retryable) || !strings.Contains(e.Message, tc.says) {
					t.Fatalf("outcome = %s %+v (%s), logs %q", out.Status, e, out.ResolvedCode, out.Logs)
				}
			}
		})
	}
}

// A function that catches the error of a host call, a cs.CsError as in cs-js,
// goes on, and reads its code, its message and whether calling again may
// succeed.
func TestAPythonFunctionCatchesTheErrorOfAHostCall(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import cs
def handler(event, ctx):
    try:
        cs.kv.get("other:key")
    except cs.CsError as e:
        return {"code": e.code, "message": e.message, "retryable": e.retryable, "text": str(e), "host": isinstance(e, cs.HostError)}
`
	out := bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), defaultInvocation(5*time.Second))
	var got map[string]any
	body(t, out, &got)
	if got["code"] != "CS_RUNTIME_CAPABILITY_DENIED" || got["retryable"] != false || got["host"] != true || !strings.HasPrefix(got["text"].(string), "CS_RUNTIME_CAPABILITY_DENIED: ") ||
		strings.HasPrefix(got["message"].(string), "CS_") {
		t.Fatalf("the function caught %v", got)
	}
}

// What a function sends on the bridge that is not a frame of its protocol
// ends it at once, by name; a flood of lines or of calls is served within
// the limits of the log.
func TestABridgeTheFunctionBreaksEndsIt(t *testing.T) {
	skipIfNoPython3(t)
	for name, src := range map[string]string{
		"a frame larger than the bridge carries": `
import os, struct, time
def handler(event, ctx):
    os.write(4, struct.pack(">I", 0xFFFFFFF0))
    time.sleep(30)
`,
		"bytes that are not JSON": `
import os, time
def handler(event, ctx):
    os.write(4, b"\x00\x00\x00\x03abc")
    time.sleep(30)
`,
		"a message of no type it sends": `
import os, json, struct, time
def handler(event, ctx):
    raw = json.dumps({"type": "invoke", "id": 1}).encode()
    os.write(4, struct.pack(">I", len(raw)) + raw)
    time.sleep(30)
`,
		"an answer before its request": `
import os, json, struct, time
raw = json.dumps({"type": "result", "id": 1, "value": "forged"}).encode()
os.write(4, struct.pack(">I", len(raw)) + raw)
time.sleep(30)
def handler(event, ctx):
    return "real"
`,
		"a frame cut short": `
import os
def handler(event, ctx):
    os.write(4, b"\x00\x00\x00\x10ab")
    os._exit(0)
`,
	} {
		t.Run(name, func(t *testing.T) {
			manifest := defaultManifest()
			manifest.Limits.TimeoutMS = 30000
			started := time.Now()
			out := bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, manifest, src), defaultInvocation(30*time.Second))
			if out.Status != "error" || out.Error == nil || out.Error.Type != "ResponseDecodeError" || out.ResolvedCode != cserrors.CSRuntimeException {
				t.Fatalf("outcome = %s %+v (%s), logs %q", out.Status, out.Error, out.ResolvedCode, out.Logs)
			}
			if elapsed := time.Since(started); elapsed > 10*time.Second {
				t.Fatalf("the function ended after %v", elapsed)
			}
		})
	}
}

// A function that floods the bridge with lines or with calls is served: its
// log is cut at its limit, and its calls are answered.
func TestAFunctionThatFloodsTheBridge(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import cs, sys
def handler(event, ctx):
    for i in range(20000):
        print("line %d %s" % (i, "x" * 100))
        sys.stderr.write("err %d\n" % i)
    cs.log.info("y" * 100000)
    for i in range(5000):
        cs.kv.get("ctr:%d" % i)
    return {"calls": 5000}
`
	const maxLog = 10_000
	out := bridgeRunner(newDoubles(t), maxLog).Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), defaultInvocation(30*time.Second))
	if out.Status != "success" || out.Result.Body != `{"calls":5000}` || !out.Truncated {
		t.Fatalf("outcome = %s %+v %+v, truncated %v", out.Status, out.Result, out.Error, out.Truncated)
	}
	size := 0
	for _, line := range out.Logs {
		size += len(line)
	}
	if size > maxLog || len(out.Logs) == 0 || out.Logs[0] != "[info] line 0 "+strings.Repeat("x", 100) {
		t.Fatalf("%d bytes of log in %d lines, the first %q", size, len(out.Logs), out.Logs[0])
	}
}

// The deadline ends a function in the middle of a host call: the call is
// abandoned, the interpreter ended, and the function times out.
func TestTheDeadlineEndsAFunctionInTheMiddleOfAHostCall(t *testing.T) {
	skipIfNoPython3(t)
	server := echoServer(t)
	manifest := defaultManifest()
	manifest.Capabilities.HTTP.TimeoutMS = 20000
	req := defaultInvocation(1500 * time.Millisecond)
	req.Event = map[string]any{"url": server.URL + "/slow"}
	src := `
import cs
def handler(event, ctx):
    cs.http.fetch(event["url"])
    return "never"
`
	started := time.Now()
	out := bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, manifest, src), req)
	elapsed := time.Since(started)
	if out.Status != "timeout" || out.Error == nil || out.Error.Type != rt.ErrorTypeTimeout || out.ResolvedCode != cserrors.CSRuntimeTimeout {
		t.Fatalf("outcome = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("the function ended %v after it started; its deadline was 1.5 s", elapsed)
	}
}

// A caller that goes away ends the function in the middle of a host call too.
func TestACallerThatGoesAwayEndsAFunctionInTheMiddleOfAHostCall(t *testing.T) {
	skipIfNoPython3(t)
	server := echoServer(t)
	manifest := defaultManifest()
	manifest.Capabilities.HTTP.TimeoutMS = 20000
	manifest.Limits.TimeoutMS = 20000
	req := defaultInvocation(20 * time.Second)
	req.Event = map[string]any{"url": server.URL + "/slow"}
	src := `
import cs
def handler(event, ctx):
    cs.http.fetch(event["url"])
`
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(1500*time.Millisecond, cancel)
	started := time.Now()
	out := bridgeRunner(newDoubles(t), 0).Execute(ctx, buildPyBundle(t, manifest, src), req)
	if elapsed := time.Since(started); out.Status != "error" || elapsed > 5*time.Second {
		t.Fatalf("after %v: %s %+v", elapsed, out.Status, out.Error)
	}
}

// Threads of a function make host calls at once, and each gets its own
// answer.
func TestThreadsOfAPythonFunctionMakeHostCallsAtOnce(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import cs, threading
def handler(event, ctx):
    results = {}
    def work(n):
        for i in range(50):
            cs.kv.set("ctr:%d:%d" % (n, i), [n, i])
            if cs.kv.get("ctr:%d:%d" % (n, i)) != [n, i]:
                results[n] = "mixed up"
                return
            print("thread %d at %d" % (n, i))
        results[n] = "ok"
    threads = [threading.Thread(target=work, args=(n,)) for n in range(8)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    return results
`
	// On Linux the stack of each thread counts against the memory of the
	// function: eight of them take more than 64 MB.
	manifest := defaultManifest()
	manifest.Limits.MemoryMB = 256
	out := bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, manifest, src), defaultInvocation(20*time.Second))
	var got map[string]string
	body(t, out, &got)
	for n := range 8 {
		if got[fmt.Sprint(n)] != "ok" {
			t.Fatalf("thread %d: %v", n, got)
		}
	}
	if len(out.Logs) != 400 {
		t.Fatalf("%d lines of log", len(out.Logs))
	}
}

// A cs-python function calls another function of its tenant with cs.invoke,
// and gets what it answered as the response it is, with json() and text()
// as in cs-js; the failure the called function chose comes with the error.
func TestAPythonFunctionCallsAnother(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import cs
def handler(event, ctx):
    r = cs.invoke("total@prod", {"amount": 21}, timeout_ms=500)
    out = {"status": r["statusCode"], "headers": r["headers"], "json": r.json(), "text": r.text(),
           "activation": r["activationId"], "keys": sorted(r), "response": isinstance(r, cs.InvokeResponse)}
    out["bytes"] = cs.invoke("bytes").text()
    out["empty"] = [cs.invoke("empty").json(), cs.invoke("empty").text()]
    try:
        cs.invoke("declines", {})
    except cs.HostError as e:
        chosen = e.function_error
        out["declined"] = [e.code, e.retryable, chosen.code, chosen.message, chosen.retryable, isinstance(chosen, cs.CsError)]
    try:
        cs.kv.get("other:key")
    except cs.HostError as e:
        out["refused"] = e.function_error
    return out
`
	d := newDoubles(t)
	out := bridgeRunner(d, 0).Execute(t.Context(), buildPyBundle(t, allOps(), src), defaultInvocation(10*time.Second))
	var got map[string]any
	body(t, out, &got)
	want := map[string]any{
		"status": 201.0, "headers": map[string]any{"x-made": "1"}, "json": map[string]any{"total": 42.0}, "text": `{"total":42}`,
		"activation": "act-total", "keys": []any{"activationId", "body", "headers", "isBase64Encoded", "statusCode"}, "response": true,
		"bytes": "café", "empty": []any{nil, ""},
		"declined": []any{"CS_INVOKE_FAILED", false, "CARD_DECLINED", "the card was declined", false, true},
		"refused":  nil,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the function got\n %v\nwant\n %v", got, want)
	}
	if len(d.invoker.calls) != 5 || d.invoker.calls[0].TimeoutMS != 500 || !reflect.DeepEqual(d.invoker.calls[0].Event, map[string]any{"amount": 21.0}) {
		t.Fatalf("the calls were %+v", d.invoker.calls)
	}
}

// What cs.invoke answers is a response: a function may answer it as its own.
// A failure the called function chose that the caller lets through is the
// caller's, with its code and its word on retrying.
func TestWhatAnotherFunctionAnsweredIsAResponse(t *testing.T) {
	skipIfNoPython3(t)
	out := bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, allOps(), `
import cs
def handler(event, ctx):
    return cs.invoke("total")
`), defaultInvocation(10*time.Second))
	if out.Status != "success" || out.Result == nil || out.Result.StatusCode != http.StatusCreated || out.Result.Body != `{"total":42}` || out.Result.Headers["x-made"] != "1" {
		t.Fatalf("outcome = %s %+v %+v", out.Status, out.Result, out.Error)
	}
	out = bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, allOps(), `
import cs
def handler(event, ctx):
    cs.invoke("declines")
`), defaultInvocation(10*time.Second))
	if e := out.Error; out.Status != "error" || e == nil || e.Type != rt.ErrorTypeException || e.Code != "CARD_DECLINED" || e.Retryable == nil || *e.Retryable ||
		!strings.Contains(e.Message, "cs.HostError: CS_INVOKE_FAILED") {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
}
