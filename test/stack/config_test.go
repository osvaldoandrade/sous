//go:build stack

package stack

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

// configManifest is the manifest of the functions of these tests, with what
// extra adds after the handler.
func configManifest(extra string) string {
	return `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",` + extra + `
 "limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":8},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set"]},"codeq":{"publishTopics":["e2e.*"]},"http":{"allowHosts":[],"timeoutMs":1000}}}`
}

// draftOf creates the function name and uploads a draft of source with
// manifest, and returns its ID.
func (in *installation) draftOf(name, manifest, source string) string {
	in.t.Helper()
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"function.js": encode(source), "manifest.json": encode(manifest)},
	}, &draft)
	return draft.ID
}

// callers are the roles of the versions of these tests: those of the stack's
// token.
func callers() map[string]any {
	return map[string]any{"invoke_http_roles": []string{"cs:function:invoke:http", "cs:function:invoke:api"}}
}

// The capabilities of a version are those of its manifest, the ones the
// runtime applies, on the real stack: a publish that names others is refused
// for config.capabilities, and one that repeats them stores the manifest's.
func TestTheCapabilitiesOfAVersionAreTheManifestsOnTheStack(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("caps_%d", time.Now().UnixNano())
	draft := in.draftOf(name, configManifest(""), `export default async function(){ return { statusCode: 200, body: "ok" }; }`)
	publish := func(caps map[string]any) (int, []byte) {
		status, _, body := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(name)+"/versions",
			map[string]any{"draft_id": draft, "alias": "prod", "config": map[string]any{"authz": callers(), "capabilities": caps}}, nil)
		return status, body
	}
	wider := map[string]any{
		"kv": map[string]any{"prefixes": []string{""}, "ops": []string{"get", "set", "del"}}, "codeq": map[string]any{"publish_topics": []string{"e2e.*"}},
		"http": map[string]any{"allow_hosts": []string{"*"}, "timeout_ms": 1000},
	}
	status, body := publish(wider)
	var refusal struct {
		Error struct {
			Code    string `json:"code"`
			Details []struct {
				Field string `json:"field"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &refusal); err != nil || status != http.StatusBadRequest || refusal.Error.Code != "CS_VALIDATION_FAILED" ||
		len(refusal.Error.Details) != 1 || refusal.Error.Details[0].Field != "config.capabilities" {
		t.Fatalf("a publish with wider capabilities than the manifest's: %d %s", status, body)
	}
	manifests := map[string]any{
		"kv": map[string]any{"prefixes": []any{"e2e:"}, "ops": []any{"get", "set"}}, "codeq": map[string]any{"publish_topics": []any{"e2e.*"}},
		"http": map[string]any{"allow_hosts": []any{}, "timeout_ms": float64(1000)},
	}
	if status, body := publish(manifests); status != http.StatusCreated {
		t.Fatalf("a publish that repeats the manifest's capabilities: %d %s", status, body)
	}
	var version struct {
		Config struct {
			Capabilities map[string]any `json:"capabilities"`
		} `json:"config"`
	}
	in.api(http.StatusOK, http.MethodGet, in.functionPath(name)+"/versions/1", nil, &version)
	if !reflect.DeepEqual(version.Config.Capabilities, manifests) {
		t.Fatalf("the version has the capabilities %v, want the manifest's %v", version.Config.Capabilities, manifests)
	}
}

// A version runs on the runtime of its function, on the real stack: a draft
// whose manifest names another runtime than the function's is refused for
// manifest.runtime, and one of the function's runtime is published.
func TestAVersionKeepsToTheRuntimeOfItsFunctionOnTheStack(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("runtime_%d", time.Now().UnixNano())
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	publish := func(files map[string]string) (int, []byte) {
		t.Helper()
		var draft struct {
			ID string `json:"draft_id"`
		}
		in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{"files": files}, &draft)
		status, _, body := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(name)+"/versions",
			map[string]any{"draft_id": draft.ID, "alias": "prod", "config": map[string]any{"authz": callers()}}, nil)
		return status, body
	}
	python := strings.Replace(configManifest(""), `"runtime":"cs-js","entry":"function.js"`, `"runtime":"cs-python","entry":"function.py"`, 1)
	status, body := publish(map[string]string{"manifest.json": encode(python), "function.py": encode("def handler(event, ctx):\n    return {}\n")})
	var refusal struct {
		Error struct {
			Code    string `json:"code"`
			Details []struct {
				Field string `json:"field"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &refusal); err != nil || status != http.StatusBadRequest || refusal.Error.Code != "CS_VALIDATION_FAILED" ||
		len(refusal.Error.Details) != 1 || refusal.Error.Details[0].Field != "manifest.runtime" {
		t.Fatalf("a cs-python draft for a cs-js function: %d %s", status, body)
	}
	if status, body := publish(map[string]string{"manifest.json": encode(configManifest("")), "function.js": encode(`export default async function(){ return { statusCode: 200 }; }`)}); status != http.StatusCreated {
		t.Fatalf("a draft of the function's runtime: %d %s", status, body)
	}
}

// The sampling policy of a manifest is the version's on the real stack: a
// version that keeps no activation answers its callers and records nothing,
// but a call with an Idempotency-Key is recorded all the same.
func TestTheSamplingOfAVersionAppliesOnTheStack(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("sampled_%d", time.Now().UnixNano())
	draft := in.draftOf(name, configManifest(`"sampling":{"mode":"probabilistic","probability":0},`),
		`export default async function(event){ cs.log.info("call"); return { statusCode: 200, body: "ok" }; }`)
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions",
		map[string]any{"draft_id": draft, "alias": "prod", "config": map[string]any{"authz": callers()}}, nil)
	var version struct {
		Config struct {
			Sampling map[string]any `json:"sampling"`
		} `json:"config"`
	}
	in.api(http.StatusOK, http.MethodGet, in.functionPath(name)+"/versions/1", nil, &version)
	if version.Config.Sampling["mode"] != "probabilistic" {
		t.Fatalf("the version has the sampling %v, not the manifest's", version.Config.Sampling)
	}

	invoke := func(headers map[string]string) string {
		t.Helper()
		status, _, body := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(name)+":invoke",
			map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}}, headers)
		var got struct {
			ID     string `json:"activation_id"`
			Status string `json:"status"`
		}
		if err := json.Unmarshal(body, &got); err != nil || status != http.StatusOK || got.Status != "success" {
			t.Fatalf("a call: %d %s", status, body)
		}
		return got.ID
	}
	activation := func(id string) int {
		status, _, _ := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+id, nil, nil)
		return status
	}
	dropped := invoke(nil)
	if status := activation(dropped); status != http.StatusNotFound {
		t.Fatalf("the activation of a call of a version that keeps none: %d", status)
	}
	if status, _, body := in.web(name, "prod", map[string]any{}, nil); status != http.StatusOK || !strings.Contains(body, "ok") {
		t.Fatalf("a web call of the version: %d %s", status, body)
	}
	keyed := invoke(map[string]string{"Idempotency-Key": fmt.Sprintf("sampled-%d", time.Now().UnixNano())})
	if status := activation(keyed); status != http.StatusOK {
		t.Fatalf("the activation of a call with an Idempotency-Key: %d", status)
	}
}
