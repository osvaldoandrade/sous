//go:build stack

package stack

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// publishCalling creates a function and publishes source under the alias
// prod, with a manifest that lets it call the functions calls lists.
func (in *installation) publishCalling(name, source string, calls ...string) {
	in.t.Helper()
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	invoke := ""
	if len(calls) > 0 {
		listed, _ := json.Marshal(calls)
		invoke = `,"invoke":{"functions":` + string(listed) + `}`
	}
	manifest := `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":10},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}` + invoke + `}}`
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"function.js": encode(source), "manifest.json": encode(manifest)},
	}, &draft)
	var version struct {
		Config struct {
			Capabilities map[string]any `json:"capabilities"`
		} `json:"config"`
	}
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": "prod",
		"config": map[string]any{"authz": map[string]any{"invoke_http_roles": []string{"cs:function:invoke:http", "cs:function:invoke:api"}}},
	}, nil)
	in.api(http.StatusOK, http.MethodGet, in.functionPath(name)+"/versions/1", nil, &version)
	if _, listed := version.Config.Capabilities["invoke"]; listed != (len(calls) > 0) {
		in.t.Fatalf("the version of %s has the capabilities %v", name, version.Config.Capabilities)
	}
}

// One function calls another with cs.invoke, on the real Tikti, CefasDB and
// codeQ, with functions in processes of their own and inside the invoker:
// the caller gets the callee's answer, both activations are on record, the
// callee as a child of the caller in the tree, and a function that calls
// itself without end stops at the depth limit.
func TestAFunctionCallsAnotherOnTheStack(t *testing.T) {
	for mode, setups := range map[string][]setup{"a process per function": nil, "in the invoker": {inPlace}} {
		t.Run(mode, func(t *testing.T) {
			in := install(t, setups...)
			suffix := fmt.Sprint(time.Now().UnixNano())
			caller, callee, loop := "checkout_"+suffix, "total_"+suffix, "loop_"+suffix
			in.publishCalling(callee, `export default function(event, ctx) {
  return { total: event.amount * 2, principal: ctx.principal.sub, depth: ctx.trigger.source.depth };
}`)
			in.publishCalling(caller, fmt.Sprintf(`export default function(event, ctx) {
  const res = cs.invoke(%q, { amount: 21 });
  return { status: res.statusCode, answer: res.json(), callee: res.activationId };
}`, callee+"@prod"), callee)
			in.publishCalling(loop, fmt.Sprintf(`export default function(event, ctx) {
  try { return cs.invoke(%q, {}).json(); } catch (e) { return { depth: ctx.trigger.source.depth || 0, error: String(e.message) }; }
}`, loop+"@prod"), loop)

			var called struct {
				ID     string `json:"activation_id"`
				Status string `json:"status"`
				Result struct {
					Body string `json:"body"`
				} `json:"result"`
			}
			in.api(http.StatusOK, http.MethodPost, in.functionPath(caller)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}}, &called)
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

			type record struct {
				ID      string `json:"activation_id"`
				Status  string `json:"status"`
				Parent  string `json:"parent_activation_id"`
				Root    string `json:"root_activation_id"`
				Trigger struct {
					Type   string         `json:"type"`
					Source map[string]any `json:"source"`
				} `json:"trigger"`
			}
			var callerRec, calleeRec record
			in.api(http.StatusOK, http.MethodGet, "/activations/"+called.ID, nil, &callerRec)
			in.api(http.StatusOK, http.MethodGet, "/activations/"+answer.Callee, nil, &calleeRec)
			if callerRec.Status != "success" || callerRec.Parent != "" || callerRec.Root != called.ID {
				t.Fatalf("the caller's activation: %+v", callerRec)
			}
			if calleeRec.Status != "success" || calleeRec.Trigger.Type != "invoke" || calleeRec.Parent != called.ID || calleeRec.Root != called.ID {
				t.Fatalf("the callee's activation: %+v", calleeRec)
			}
			var tree struct {
				Tree struct {
					ID       string `json:"activation_id"`
					Children []struct {
						ID          string `json:"activation_id"`
						Function    string `json:"function"`
						TriggerType string `json:"trigger_type"`
						Status      string `json:"status"`
					} `json:"children"`
				} `json:"tree"`
			}
			in.api(http.StatusOK, http.MethodGet, "/activations/"+called.ID+"/tree", nil, &tree)
			if children := tree.Tree.Children; len(children) != 1 || children[0].ID != answer.Callee || children[0].Function != callee ||
				children[0].TriggerType != "invoke" || children[0].Status != "success" {
				t.Fatalf("the tree of the caller: %+v", tree.Tree)
			}

			// A function that calls itself ends at the depth limit, 8.
			status, _, body := in.web(loop, "prod", map[string]any{}, nil)
			if status != http.StatusOK || !strings.Contains(body, `"depth":8`) || !strings.Contains(body, "CS_INVOKE_DEPTH_EXCEEDED") {
				t.Fatalf("a function that calls itself answered %d %s", status, body)
			}
		})
	}
}
