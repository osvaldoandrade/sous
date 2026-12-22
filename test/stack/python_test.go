//go:build stack

package stack

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// publishPython uploads function.py and publishes it under an alias, with a
// manifest that grants every op on keys under e2e: and the topics e2e.*.
func (in *installation) publishPython(name, source, alias string) int64 {
	in.t.Helper()
	manifest := `{"schema":"cs.function.script.v1","runtime":"cs-python","entry":"function.py","handler":"default",
 "limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":4},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del","incr","setIf"]},"codeq":{"publishTopics":["e2e.*"]},"http":{"allowHosts":[],"timeoutMs":1000}}}`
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
