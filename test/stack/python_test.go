//go:build stack

package stack

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// publishPython uploads function.py and publishes it under an alias, with a
// manifest that grants every op on keys under e2e:, the topics e2e.* and
// the functions calls lists.
func (in *installation) publishPython(name, source, alias string, calls ...string) int64 {
	in.t.Helper()
	invoke := ""
	if len(calls) > 0 {
		listed, _ := json.Marshal(calls)
		invoke = `,"invoke":{"functions":` + string(listed) + `}`
	}
	manifest := `{"schema":"cs.function.script.v1","runtime":"cs-python","entry":"function.py","handler":"default",
 "limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":4},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del","incr","setIf"]},"codeq":{"publishTopics":["e2e.*"]},"http":{"allowHosts":[],"timeoutMs":1000}` + invoke + `}}`
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"function.py": encode(source), "manifest.json": encode(manifest)},
	}, &draft)
	var version struct {
		Version int64 `json:"version"`
	}
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": alias,
		"config": map[string]any{"timeout_ms": 5000, "max_concurrency": 4, "authz": map[string]any{
			"invoke_http_roles": []string{"cs:function:invoke:http", "cs:function:invoke:api"},
		}},
	}, &version)
	return version.Version
}

// A cs-python function on the real Tikti, CefasDB and codeQ: its host calls go
// over the bridge to the tenant's store in CefasDB and to codeQ, a cs-js
// function of the same tenant reads what it stored as it stored it, what it
// prints is its log and not its answer, and the manifest refuses a key it
// does not grant.
func TestAPythonFunctionKeepsItsKeysOnTheStack(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("cs-server runs cs-python functions with the python3 on its PATH: %v", err)
	}
	in := install(t)
	suffix := fmt.Sprint(time.Now().UnixNano())
	py, js := "py_"+suffix, "pyread_"+suffix
	counter, doc := "e2e:"+py+":n", "e2e:"+py+":doc"
	source := fmt.Sprintf(`import cs
def handler(event, ctx):
    if event.get("refused"):
        cs.kv.get("other:key")
    n = cs.kv.incr(%[1]q)
    cs.kv.set_if(%[2]q, {"b": [1, 2.50], "a": "x"}, if_absent=True)
    cs.codeq.publish("e2e.python", {"n": n})
    print("run", n, '{"statusCode": 500}')
    if event.get("fail"):
        raise cs.CsError("PY_FAILED", "asked to fail", retryable=False)
    return {"statusCode": 200, "body": "py/%%d" %% n}
`, counter, doc)
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": py, "runtime": "cs-python", "entry": "function.py"}, nil)
	if v := in.publishPython(py, source, "prod"); v != 1 {
		t.Fatalf("the first version is %d", v)
	}
	in.wantAnswer(py, "py/1")
	in.wantAnswer(py, "py/2")

	// A cs-js function of the tenant reads the keys as the Python one
	// stored them: the counter as a number, the document as JSON.
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": js}, nil)
	in.publish(js, fmt.Sprintf(`export default async function(){
  return { statusCode: 200, body: JSON.stringify([cs.kv.get(%q), cs.kv.get(%q)]) };
}`, counter, doc), "prod")
	in.wantAnswer(js, `[2,{"a":"x","b":[1,2.5]}]`)

	type invocation struct {
		ID     string `json:"activation_id"`
		Status string `json:"status"`
		Error  struct {
			Type      string `json:"type"`
			Message   string `json:"message"`
			Code      string `json:"code"`
			Retryable *bool  `json:"retryable"`
		} `json:"error"`
	}
	var failed invocation
	in.api(http.StatusOK, http.MethodPost, in.functionPath(py)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{"fail": true}}, &failed)
	if failed.Status != "error" || failed.Error.Type != "Exception" || failed.Error.Code != "PY_FAILED" || failed.Error.Retryable == nil || *failed.Error.Retryable {
		t.Fatalf("a failure the function chose = %+v", failed)
	}
	var logs struct {
		Chunks []string `json:"chunks"`
	}
	in.api(http.StatusOK, http.MethodGet, "/activations/"+failed.ID+"/logs", nil, &logs)
	if len(logs.Chunks) != 1 || logs.Chunks[0] != `[info] run 3 {"statusCode": 500}` {
		t.Fatalf("the log of the activation = %q", logs.Chunks)
	}

	var refused invocation
	in.api(http.StatusOK, http.MethodPost, in.functionPath(py)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{"refused": true}}, &refused)
	if refused.Status != "error" || refused.Error.Type != "Exception" || !strings.Contains(refused.Error.Message, "cs.HostError: CS_RUNTIME_CAPABILITY_DENIED") {
		t.Fatalf("a key the manifest does not grant = %+v", refused)
	}
}

// A cs-python function calls a cs-js one with cs.invoke on the real Tikti,
// CefasDB and codeQ, with functions in processes of their own and inside the
// invoker: it gets the callee's answer, the callee runs as its child, a
// failure the callee chose that the caller lets through is the caller's, and
// a function the manifest does not list is refused.
func TestAPythonFunctionCallsAnotherOnTheStack(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("cs-server runs cs-python functions with the python3 on its PATH: %v", err)
	}
	for mode, setups := range map[string][]setup{"a process per function": nil, "in the invoker": {inPlace}} {
		t.Run(mode, func(t *testing.T) {
			in := install(t, setups...)
			suffix := fmt.Sprint(time.Now().UnixNano())
			caller, callee, declines := "pycaller_"+suffix, "total_"+suffix, "declines_"+suffix
			in.publishCalling(callee, `export default function(event, ctx) {
  return { total: event.amount * 2, principal: ctx.principal.sub, depth: ctx.trigger.source.depth };
}`)
			in.publishCalling(declines, `export default function() {
  throw new CsError("CARD_DECLINED", "the card was declined", { retryable: false });
}`)
			in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": caller, "runtime": "cs-python", "entry": "function.py"}, nil)
			in.publishPython(caller, fmt.Sprintf(`import cs
def handler(event, ctx):
    if event.get("decline"):
        cs.invoke(%[2]q)
    if event.get("unlisted"):
        try:
            cs.invoke("unlisted")
        except cs.HostError as e:
            return {"refused": e.code}
    r = cs.invoke(%[1]q, {"amount": 21})
    return {"status": r["statusCode"], "answer": r.json(), "callee": r["activationId"]}
`, callee+"@prod", declines+"@prod"), "prod", callee, declines)

			type invocation struct {
				ID     string `json:"activation_id"`
				Status string `json:"status"`
				Result struct {
					Body string `json:"body"`
				} `json:"result"`
				Error struct {
					Type      string `json:"type"`
					Code      string `json:"code"`
					Retryable *bool  `json:"retryable"`
				} `json:"error"`
			}
			invoke := func(event map[string]any) invocation {
				var out invocation
				in.api(http.StatusOK, http.MethodPost, in.functionPath(caller)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": event}, &out)
				return out
			}
			called := invoke(map[string]any{})
			var answer struct {
				Status int `json:"status"`
				Answer struct {
					Total     float64 `json:"total"`
					Principal string  `json:"principal"`
					Depth     float64 `json:"depth"`
				} `json:"answer"`
				Callee string `json:"callee"`
			}
			if err := json.Unmarshal([]byte(called.Result.Body), &answer); err != nil || called.Status != "success" {
				t.Fatalf("the caller answered %+v: %v", called, err)
			}
			if answer.Status != http.StatusOK || answer.Answer.Total != 42 || answer.Answer.Principal != "function:default/"+caller || answer.Answer.Depth != 1 || answer.Callee == "" {
				t.Fatalf("the caller got %+v", answer)
			}
			var calleeRec struct {
				Status string `json:"status"`
				Parent string `json:"parent_activation_id"`
			}
			in.api(http.StatusOK, http.MethodGet, "/activations/"+answer.Callee, nil, &calleeRec)
			if calleeRec.Status != "success" || calleeRec.Parent != called.ID {
				t.Fatalf("the callee's activation: %+v", calleeRec)
			}

			declined := invoke(map[string]any{"decline": true})
			if declined.Status != "error" || declined.Error.Type != "Exception" || declined.Error.Code != "CARD_DECLINED" || declined.Error.Retryable == nil || *declined.Error.Retryable {
				t.Fatalf("a failure the callee chose = %+v", declined)
			}
			refused := invoke(map[string]any{"unlisted": true})
			if refused.Status != "success" || refused.Result.Body != `{"refused":"CS_RUNTIME_CAPABILITY_DENIED"}` {
				t.Fatalf("a function the manifest does not list = %+v", refused)
			}
		})
	}
}

// A function process keeps the interpreter of a cs-python function for the
// next invocation of the same version, on the real stack: the module counts
// its invocations in a global, which the next invocation finds, while a new
// version starts from a fresh import, and so does every invocation in the
// invoker, which keeps no interpreter.
func TestAPythonFunctionKeepsItsInterpreterOnTheStack(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("cs-server runs cs-python functions with the python3 on its PATH: %v", err)
	}
	source := `runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    return {"statusCode": 200, "body": str(runs)}
`
	for mode, tc := range map[string]struct {
		setups []setup
		kept   bool
	}{"a process per function": {nil, true}, "in the invoker": {[]setup{inPlace}, false}} {
		t.Run(mode, func(t *testing.T) {
			in := install(t, tc.setups...)
			name := fmt.Sprintf("pykept_%d", time.Now().UnixNano())
			in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name, "runtime": "cs-python", "entry": "function.py"}, nil)
			in.publishPython(name, source, "prod")
			most := 0
			for range 5 {
				var runs int
				if _, err := fmt.Sscan(in.invoke(name, map[string]any{}), &runs); err != nil {
					t.Fatal(err)
				}
				most = max(most, runs)
			}
			if kept := most > 1; kept != tc.kept {
				t.Fatalf("five invocations one after another counted up to %d", most)
			}
			// A new version is another function to its interpreter.
			in.publishPython(name, source, "prod")
			if got := in.invoke(name, map[string]any{}); got != "1" {
				t.Fatalf("the first invocation of the new version counted %s", got)
			}
		})
	}
}

// scratchOf gives the scratch directory of every cs-python interpreter a quota
// of megabytes (cs_invoker_pool.limits.python_scratch_mb).
func scratchOf(megabytes int) setup {
	return func(in *installation, config string) string {
		const depth = "    invoke_depth: 8\n"
		if !strings.Contains(config, depth) {
			in.t.Fatal("the configuration has no limits of the invoker")
		}
		// A configuration written before the setting was has no line of it.
		config = strings.Replace(config, "    python_scratch_mb: 64\n", "", 1)
		return strings.Replace(config, depth, fmt.Sprintf("%s    python_scratch_mb: %d\n", depth, megabytes), 1)
	}
}

// The quota an installation gives the scratch directory of cs-python
// interpreters holds a function on the real stack: no file it writes grows
// beyond it, and what it leaves from one invocation to the next does not
// either. An interpreter in namespaces of its own is refused the write; one
// that runs as the user of the server is replaced after the invocation that
// left too much.
func TestAPythonFunctionIsHeldToTheQuotaOfItsScratchOnTheStack(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("cs-server runs cs-python functions with the python3 on its PATH: %v", err)
	}
	in := install(t, scratchOf(2))
	name := fmt.Sprintf("pyscratch_%d", time.Now().UnixNano())
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name, "runtime": "cs-python", "entry": "function.py"}, nil)
	in.publishPython(name, `import errno, os, tempfile
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    path = os.path.join(tempfile.gettempdir(), "file-%d" % runs)
    try:
        with open(path, "wb") as f:
            for _ in range(event["megabytes"]):
                f.write(bytes(1 << 20))
        stopped = "nothing"
    except OSError as e:
        stopped = errno.errorcode.get(e.errno, str(e.errno))
    isolated = "isolated" if os.getcwd() == "/work" else "shared"
    return {"statusCode": 200, "body": "%d %d %s %s" % (runs, os.path.getsize(path), stopped, isolated)}
`, "prod")
	// write has the function write megabytes to a new file, and returns what
	// it answered and where its interpreter runs, isolated or shared.
	write := func(megabytes int) (answer, place string) {
		body := in.invoke(name, map[string]any{"megabytes": megabytes})
		last := strings.LastIndex(body, " ")
		if last < 0 {
			t.Fatalf("the function answered %q", body)
		}
		return body[:last], body[last+1:]
	}
	// 3 MB to one file, with 2 MB of scratch and 64 MB of memory.
	first, place := write(3)
	if want := fmt.Sprintf("1 %d EFBIG", 2<<20); first != want {
		t.Fatalf("a function that writes a file of 3 MB with python_scratch_mb: 2 answered %q (%s), want %q", first, place, want)
	}
	// The file of 2 MB is still there for the next invocation of the kept
	// interpreter, which has no room for another megabyte.
	want := []string{"2 0 ENOSPC", "3 0 ENOSPC"}
	if place == "shared" {
		// The directory holds its quota, and the interpreter is kept; with a
		// megabyte more it is replaced, and the next one starts afresh.
		want = []string{fmt.Sprintf("2 %d nothing", 1<<20), fmt.Sprintf("1 %d nothing", 1<<20)}
	}
	for i, wanted := range want {
		if got, _ := write(1); got != wanted {
			t.Fatalf("invocation %d of a function that writes a megabyte more, in a %s scratch directory of 2 MB, answered %q, want %q", i+2, place, got, wanted)
		}
	}
}
