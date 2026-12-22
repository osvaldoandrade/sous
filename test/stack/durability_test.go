//go:build stack

package stack

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// activationLag is how long after its answer the activation of a function
// with durability async may take to be readable here. The invoker writes it
// within one or two writes of CefasDB, some milliseconds; the bound leaves
// room for a loaded machine.
const activationLag = 2 * time.Second

// createDurable creates a function whose manifest names a durability, and
// publishes it under the alias prod without naming one, so that the version
// takes the manifest's.
func (in *installation) createDurable(name, source, durability string) {
	in.t.Helper()
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	manifest := `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":8},"durability":"` + durability + `",
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del"]},"codeq":{"publishTopics":["e2e.*"]},"http":{"allowHosts":[],"timeoutMs":1000}}}`
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"function.js": encode(source), "manifest.json": encode(manifest)},
	}, &draft)
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": "prod",
		"config": map[string]any{"authz": map[string]any{
			"invoke_http_roles": []string{"cs:function:invoke:http", "cs:function:invoke:api"},
		}},
	}, nil)
}

// readable waits until the activation can be read, for up to activationLag
// after answered, and returns how long after answered it was found.
func (in *installation) readable(id string, answered time.Time) time.Duration {
	in.t.Helper()
	for {
		status, _, body := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+id, nil, nil)
		found := time.Since(answered)
		switch {
		case status == http.StatusOK:
			var rec activation
			if err := json.Unmarshal(body, &rec); err != nil || rec.Status != "success" {
				in.t.Fatalf("activation %s: %s", id, body)
			}
			return found
		case status != http.StatusNotFound:
			in.t.Fatalf("activation %s: %d %s", id, status, body)
		case found > activationLag:
			in.t.Fatalf("activation %s is not readable %v after its answer", id, activationLag)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// A function whose durability is async is answered before its activations
// are written, on the real Tikti, CefasDB and codeQ: every activation a
// synchronous call was answered with becomes readable within the lag, with
// its log and in the list of the function, and the invoker says how many it
// wrote together. A call with an Idempotency-Key is recorded before its
// answer all the same.
func TestTheActivationsOfAnAsyncFunctionBecomeReadable(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("later_%d", time.Now().UnixNano())
	in.createDurable(name, `export default async function(event, ctx){ cs.log.info("call " + event.n); return { statusCode: 200, body: "ok " + event.n }; }`, "async")
	var version struct {
		Config struct {
			Durability string `json:"durability"`
		} `json:"config"`
	}
	in.api(http.StatusOK, http.MethodGet, in.functionPath(name)+"/versions/1", nil, &version)
	if version.Config.Durability != "async" {
		t.Fatalf("the version has the durability %q, not the manifest's", version.Config.Durability)
	}

	const calls = 60
	ids := make([]string, calls)
	answered := make([]time.Time, calls)
	for i := range calls {
		var got struct {
			ID     string `json:"activation_id"`
			Status string `json:"status"`
		}
		in.api(http.StatusOK, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{"n": i}}, &got)
		if got.Status != "success" || got.ID == "" {
			t.Fatalf("call %d: %+v", i, got)
		}
		ids[i], answered[i] = got.ID, time.Now()
	}
	var slowest time.Duration
	for i, id := range ids {
		slowest = max(slowest, in.readable(id, answered[i]))
		var logs struct {
			Chunks []string `json:"chunks"`
		}
		in.api(http.StatusOK, http.MethodGet, "/activations/"+id+"/logs", nil, &logs)
		if text := strings.Join(logs.Chunks, "\n"); !strings.Contains(text, "call "+strconv.Itoa(i)) {
			t.Fatalf("the log of call %d: %q", i, text)
		}
	}
	t.Logf("the slowest of %d activations was readable %v after its answer", calls, slowest)
	var listed struct {
		Items []struct {
			ID string `json:"activation_id"`
		} `json:"items"`
	}
	in.api(http.StatusOK, http.MethodGet, "/activations?namespace=default&function="+name+"&limit=100", nil, &listed)
	if len(listed.Items) != calls {
		t.Fatalf("the function lists %d activations, want %d", len(listed.Items), calls)
	}

	// The invoker wrote them later, and lost none.
	_, _, metrics := in.request(http.MethodGet, in.invoker+"/metrics", nil, nil)
	if n := metricValue(t, metrics, "cs_invoker_activation_batch_records_total"); n < calls {
		t.Fatalf("the invoker wrote %v activations after their answers, want at least %d", n, calls)
	}
	if n := metricValue(t, metrics, "cs_invoker_activation_write_failures_total"); n != 0 {
		t.Fatalf("%v activations were not written", n)
	}

	// With an Idempotency-Key the activation is on record when the call is
	// answered: a repeat of the call must find it.
	status, _, body := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(name)+":invoke",
		map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{"n": -1}},
		map[string]string{"Idempotency-Key": fmt.Sprintf("durable-%d", time.Now().UnixNano())})
	var keyed struct {
		ID string `json:"activation_id"`
	}
	if err := json.Unmarshal(body, &keyed); status != http.StatusOK || err != nil || keyed.ID == "" {
		t.Fatalf("a call with an Idempotency-Key: %d %s", status, body)
	}
	if status, _, body := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+keyed.ID, nil, nil); status != http.StatusOK {
		t.Fatalf("the activation of a call with an Idempotency-Key, right after its answer: %d %s", status, body)
	}
}

// metricValue reads the value of a metric without labels from the text of
// /metrics.
func metricValue(t *testing.T, metrics []byte, name string) float64 {
	t.Helper()
	m := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(name) + ` (\S+)$`).FindSubmatch(metrics)
	if m == nil {
		t.Fatalf("/metrics has no %s", name)
	}
	v, err := strconv.ParseFloat(string(m[1]), 64)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
