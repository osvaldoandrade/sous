//go:build stack

package stack

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/client"
)

// spinning is a function that never returns.
const spinning = `export default async function(event, ctx){ for(;;){} }`

// busyFor is a function that keeps the runtime occupied for ms milliseconds
// and counts its runs, also those that run at once.
func busyFor(ms int, counter string) string {
	return fmt.Sprintf(`export default async function(event, ctx){
  if (event && event.read) return { statusCode: 200, body: String(cs.kv.get(%q) || 0) };
  cs.kv.incr(%q);
  const end = Date.now() + %d; while (Date.now() < end) {}
  return { statusCode: 200, body: "done" };
}`, counter, counter, ms)
}

// count asks a counting function how often it ran.
func (in *installation) count(name string) int {
	in.t.Helper()
	var got struct {
		Result struct {
			Body string `json:"body"`
		} `json:"result"`
	}
	in.api(http.StatusOK, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{"read": true}}, &got)
	var n int
	if _, err := fmt.Sscan(got.Result.Body, &n); err != nil {
		in.t.Fatalf("the counter of %s holds %q", name, got.Result.Body)
	}
	return n
}

func (in *installation) create(name, source string) {
	in.t.Helper()
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	in.publish(name, source, "prod")
}

// The invoker runs in a process of its own. The roles that take calls reach
// it over HTTP, and each recognizes the other by a token of the
// installation's key, issued by the real Tikti. A call still behaves as it
// does in one process.
func TestRolesInSeparateProcesses(t *testing.T) {
	// One invocation at a time per tenant, to reach that limit with two calls.
	in := install(t, apart, func(in *installation, config string) string {
		in.env = append(in.env, "CS_INVOKER_TENANT_INFLIGHT=1")
		return config
	})
	// The test counts the invocations of its tenant: it must be alone in it.
	in.asAdmin()
	suffix := fmt.Sprint(time.Now().UnixNano())
	hello, slow, spin := "hello_"+suffix, "slow_"+suffix, "spin_"+suffix
	in.create(hello, `export default async function(event, ctx){ cs.log.info("hi"); return { statusCode: 200, body: "from the invoker" }; }`)
	in.create(slow, busyFor(1500, "e2e:"+slow))
	in.create(spin, spinning)

	in.wantAnswer(hello, "from the invoker")
	var called struct {
		ID     string `json:"activation_id"`
		Status string `json:"status"`
	}
	in.api(http.StatusOK, http.MethodPost, in.functionPath(hello)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}}, &called)
	var logs struct {
		Chunks []string `json:"chunks"`
	}
	in.api(http.StatusOK, http.MethodGet, "/activations/"+called.ID+"/logs", nil, &logs)
	if called.Status != "success" || len(logs.Chunks) != 1 {
		t.Fatalf("the call through the control plane = %+v with the log %q", called, logs.Chunks)
	}

	// The internal endpoint is for the installation. A user's token, valid
	// for every public API, does not open it.
	status, _, answer := in.request(http.MethodPost, in.invoker+"/internal/v1/invoke", map[string]any{
		"activation_id": "x", "request_id": "x", "tenant": in.tenant, "namespace": "default", "ref": map[string]any{"function": hello, "alias": "prod"},
	}, nil)
	if status != http.StatusUnauthorized && status != http.StatusForbidden {
		t.Fatalf("a user's token at the internal endpoint: %d %s", status, answer)
	}

	// At the tenant's limit the second call is refused at once, with 429 and
	// the time to come back, instead of waiting in a queue.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		in.web(slow, "prod", map[string]any{}, nil)
	}()
	time.Sleep(300 * time.Millisecond)
	started := time.Now()
	status, header, body := in.web(hello, "prod", map[string]any{}, nil)
	if status != http.StatusTooManyRequests || header.Get("Retry-After") == "" || !strings.Contains(body, "CS_TENANT_INFLIGHT_LIMIT") || time.Since(started) > time.Second {
		t.Fatalf("a call at the tenant's limit: %d %s after %v, Retry-After %q", status, body, time.Since(started), header.Get("Retry-After"))
	}
	wg.Wait()
	in.wantAnswer(hello, "from the invoker")

	// A client that hangs up stops the function in the other process. The
	// place it held is free again right away, long before the 5 s timeout of
	// the function.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, in.gateway+"/v1/web/"+in.tenant+"/default/"+spin+"/prod", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+in.token)
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
		t.Fatalf("a function that never returns answered %d", resp.StatusCode)
	}
	cancel()
	hungUp := time.Now()
	in.eventually("free of the canceled invocation", func() error {
		if status, _, body := in.web(hello, "prod", map[string]any{}, nil); status != http.StatusOK {
			return fmt.Errorf("%d %s", status, body)
		}
		return nil
	})
	if took := time.Since(hungUp); took > 2*time.Second {
		t.Fatalf("the invoker was busy for %v after the client hung up", took)
	}

	// Without the invoker, a call fails at once and says what is missing.
	in.killProcess(0)
	started = time.Now()
	status, _, body = in.web(hello, "prod", map[string]any{}, nil)
	if status != http.StatusServiceUnavailable || !strings.Contains(body, "CS_INVOKER_UNAVAILABLE") || time.Since(started) > 2*time.Second {
		t.Fatalf("a call without the invoker: %d %s after %v", status, body, time.Since(started))
	}
	in.startProcess(0)
	in.awaitReady()
	in.wantAnswer(hello, "from the invoker")
}

// asAdmin makes the calls of the test those of the admin tenant of the
// stack, to which no stack test leaves queued work. A test that counts the
// invocations of its tenant needs one: the stack outlives its tests, and the
// work of the dev tenant that earlier tests left on the queues of the
// installation, such as the ticks of a schedule that a failed test did not
// delete, runs in every installation that follows.
func (in *installation) asAdmin() {
	in.t.Helper()
	tokens, err := client.NewAPIKeySource(stackEnv(in.t, "SOUS_STACK_ADMIN_CREDENTIAL"), client.APIKeyOptions{BaseURL: in.control})
	if err != nil {
		in.t.Fatal(err)
	}
	token, err := tokens.Token(context.Background())
	if err != nil {
		in.t.Fatal(err)
	}
	in.tenant, in.token = stackEnv(in.t, "SOUS_STACK_ADMIN_TENANT"), token
}

// Work that nobody waits for is retried: a function that fails once, with
// three attempts allowed, runs twice and ends in success. The queue holds
// the work between the attempts.
func TestQueuedWorkIsRetriedUntilItSucceeds(t *testing.T) {
	in := install(t, retrying)
	name := fmt.Sprintf("flaky_%d", time.Now().UnixNano())
	counter := "e2e:" + name
	in.create(name, fmt.Sprintf(`export default async function(event, ctx){
  if (event && event.read) return { statusCode: 200, body: String(cs.kv.get(%q) || 0) };
  const n = (cs.kv.get(%q) || 0) + 1;
  cs.kv.set(%q, n);
  if (n === 1) throw new Error("the first run fails");
  return { statusCode: 200, body: "attempt " + ctx.trigger.source.attempt };
}`, counter, counter, counter))

	var queued struct {
		ID string `json:"activation_id"`
	}
	in.api(http.StatusAccepted, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{
		"mode": "async", "ref": map[string]any{"alias": "prod"}, "event": map[string]any{},
	}, &queued)

	// The first attempt is the activation the caller was told about.
	var first activation
	in.eventually("failed at the first attempt", func() error {
		status, _, answer := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+queued.ID, nil, nil)
		_ = json.Unmarshal(answer, &first)
		if status != http.StatusOK || first.Status != "error" {
			return fmt.Errorf("%d %s", status, answer)
		}
		return nil
	})
	// The second is listed under it.
	var answer struct {
		Tree struct {
			Children []struct {
				ID     string `json:"activation_id"`
				Status string `json:"status"`
			} `json:"children"`
		} `json:"tree"`
	}
	tree := &answer.Tree
	in.eventually("succeeded at the second attempt", func() error {
		status, _, raw := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+queued.ID+"/tree", nil, nil)
		tree.Children = nil
		_ = json.Unmarshal(raw, &answer)
		if status != http.StatusOK || len(tree.Children) != 1 || tree.Children[0].Status != "success" {
			return fmt.Errorf("%d %s", status, raw)
		}
		return nil
	})
	var second struct {
		Result struct {
			Body string `json:"body"`
		} `json:"result"`
	}
	in.api(http.StatusOK, http.MethodGet, "/activations/"+tree.Children[0].ID, nil, &second)
	if second.Result.Body != "attempt 2" {
		t.Fatalf("the second attempt answered %q", second.Result.Body)
	}
	// It ran twice and, with the work done, not a third time.
	time.Sleep(3 * time.Second)
	if n := in.count(name); n != 2 {
		t.Fatalf("the function ran %d times, want 2", n)
	}
}

// codeqToken exchanges the tenant's own API key for codeQ at the real Tikti,
// as any producer of that tenant does.
func codeqToken(t *testing.T) string {
	t.Helper()
	form := url.Values{"grant_type": {"client_credentials"}, "client_secret": {stackEnv(t, "SOUS_STACK_TENANT_CREDENTIAL")}}
	resp, err := http.PostForm(stackEnv(t, "SOUS_STACK_TIKTI_URL")+"/v1/oauth2/token", form)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || out.AccessToken == "" {
		t.Fatalf("Tikti gave no token for the tenant's codeQ key (%d, %v)", resp.StatusCode, err)
	}
	return out.AccessToken
}

func codeq(t *testing.T, token, method, path string, body any) (int, []byte) {
	t.Helper()
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest(method, stackEnv(t, "SOUS_STACK_CODEQ_URL")+"/v1/codeq"+path, bytes.NewReader(raw))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, answer
}

// A function bound to a topic is the worker of that topic. A producer that
// knows nothing of Sous puts a task on the tenant's queue with codeQ's own
// API and reads, as the result of the task, what the function returned.
func TestAFunctionAnswersTheTaskOfAnotherProducer(t *testing.T) {
	in := install(t)
	suffix := fmt.Sprint(time.Now().UnixNano())
	name, topic := "worker_"+suffix, "e2e.work"+suffix
	in.create(name, `export default async function(event, ctx){
  return { statusCode: 200, body: JSON.stringify({ doubled: event.n * 2, topic: ctx.trigger.source.topic }) };
}`)
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/subscriptions", map[string]any{
		"name": "sub_" + suffix, "topic": topic, "mode": "unordered", "ref": map[string]any{"function": name, "alias": "prod"},
	}, nil)
	defer in.api(http.StatusNoContent, http.MethodDelete, "/namespaces/default/subscriptions/sub_"+suffix, nil, nil)

	token := codeqToken(t)
	taskID := "task-" + suffix
	if status, answer := codeq(t, token, http.MethodPost, "/tasks", map[string]any{"taskId": taskID, "command": topic, "payload": map[string]any{"n": 21}}); status != http.StatusAccepted {
		t.Fatalf("codeQ did not take the task: %d %s", status, answer)
	}
	var got struct {
		Result struct {
			Status string `json:"status"`
			Result struct {
				Status       string `json:"status"`
				ActivationID string `json:"activation_id"`
				Result       struct {
					StatusCode int    `json:"statusCode"`
					Body       string `json:"body"`
				} `json:"result"`
			} `json:"result"`
		} `json:"result"`
	}
	in.eventually("answered on the queue", func() error {
		status, answer := codeq(t, token, http.MethodGet, "/tasks/"+taskID+"/result", nil)
		if status != http.StatusOK {
			return fmt.Errorf("%d %s", status, answer)
		}
		return json.Unmarshal(answer, &got)
	})
	result := got.Result.Result
	if got.Result.Status != "COMPLETED" || result.Status != "success" || result.Result.StatusCode != http.StatusOK || result.Result.Body != `{"doubled":42,"topic":"`+topic+`"}` {
		t.Fatalf("the result of the task = %+v", got.Result)
	}
	// The activation the answer names is on record in Sous.
	var record activation
	in.api(http.StatusOK, http.MethodGet, "/activations/"+result.ActivationID, nil, &record)
	if record.Status != "success" || record.Trigger.Type != "subscription" {
		t.Fatalf("the activation of the task = %+v", record)
	}
}

// ticking is a function that counts the ticks of a schedule, also those that
// run at once, as the ones that waited for a restart do.
func ticking(counter string) string {
	return fmt.Sprintf(`export default async function(event, ctx){
  if (event && event.read) return { statusCode: 200, body: String(cs.kv.get(%q) || 0) };
  cs.kv.incr(%q);
  return { statusCode: 200, body: "tick" };
}`, counter, counter)
}

// The queue produces the ticks of a schedule, so they do not depend on Sous
// being up: the ticks of the time it was down are waiting when it is back,
// and each runs once.
func TestAScheduleTicksAcrossARestart(t *testing.T) {
	every, before, down, after := 2*time.Second, 7*time.Second, 5*time.Second, 6*time.Second
	if os.Getenv("SOUS_STACK_LONG") != "" {
		// A tick a minute for ten minutes, with a restart in the middle.
		every, before, down, after = time.Minute, 4*time.Minute+30*time.Second, 30*time.Second, 5*time.Minute+30*time.Second
	}
	in := install(t)
	name := fmt.Sprintf("tick_%d", time.Now().UnixNano())
	in.create(name, ticking("e2e:"+name))
	// Ticks may overlap here: after the restart the waiting ones run together.
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/schedules", map[string]any{
		"name": name, "every_seconds": int(every / time.Second), "overlap_policy": "parallel", "ref": map[string]any{"function": name, "alias": "prod"},
	}, nil)
	in.deleteLater("/namespaces/default/schedules/" + name)
	created := time.Now()

	// A new schedule waits for its first slot.
	time.Sleep(every / 2)
	if n := in.count(name); n != 0 {
		t.Fatalf("%d ticks ran before the first slot", n)
	}
	time.Sleep(before - every/2)
	in.kill()
	time.Sleep(down)
	in.start()
	time.Sleep(after)

	// Every slot of the whole time runs once, the ones of the downtime too. A
	// tick that the killed process held comes back when its lease on the
	// queue runs out, a minute later, so the count is given that long to
	// catch up with the slots. The schedule stays until then: the tick of a
	// deleted schedule does not run.
	slotsSoFar := func() int { return int(time.Since(created) / every) }
	settle := time.Now().Add(90 * time.Second)
	for in.count(name) < slotsSoFar()-1 && time.Now().Before(settle) {
		time.Sleep(500 * time.Millisecond)
	}
	in.api(http.StatusNoContent, http.MethodDelete, "/namespaces/default/schedules/"+name, nil, nil)
	slots := slotsSoFar()
	time.Sleep(every + 2*time.Second)
	// The slot at either end of the measurement may fall on either side of it.
	n := in.count(name)
	if n < slots-1 || n > slots+1 {
		t.Fatalf("%d ticks ran in %d slots of %v", n, slots, every)
	}
	t.Logf("%d ticks in %d slots of %v, with %v down in the middle", n, slots, every, down)
	// The schedule is gone from the queue: nothing ticks any more.
	time.Sleep(2 * every)
	if later := in.count(name); later != n {
		t.Fatalf("%d more ticks after the schedule was deleted", later-n)
	}
}

// scheduleAnswer is what the routes of a schedule answer.
type scheduleAnswer struct {
	Name         string `json:"name"`
	EverySeconds int    `json:"every_seconds"`
	Ref          struct {
		Function string `json:"function"`
	} `json:"ref"`
	Enabled     bool  `json:"enabled"`
	CreatedAtMS int64 `json:"created_at_ms"`
}

// A schedule follows a PUT, on the real codeQ and CefasDB. Created to tick
// once a day, it runs nothing while the test lasts. Changed to tick every
// two seconds and to run another function, it ticks by the new rule, and
// every tick runs the function the schedule names now. Changed back to once
// a day, it stops. A PUT of a schedule that does not exist is 404 and makes
// none.
func TestAScheduleFollowsItsUpdateOnTheRealQueue(t *testing.T) {
	const every = 2 * time.Second
	in := install(t)
	suffix := fmt.Sprint(time.Now().UnixNano())
	first, second, name := "tickfirst_"+suffix, "ticksecond_"+suffix, "upd_"+suffix
	in.create(first, ticking("e2e:"+first))
	in.create(second, ticking("e2e:"+second))
	path := "/namespaces/default/schedules/" + name
	body := func(seconds int, function string) map[string]any {
		// Ticks may overlap: none of them waits for the one before.
		return map[string]any{"every_seconds": seconds, "overlap_policy": "parallel", "ref": map[string]any{"function": function, "alias": "prod"}}
	}
	daily := body(86400, first)
	daily["name"] = name
	var created scheduleAnswer
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/schedules", daily, &created)
	in.deleteLater(path)
	time.Sleep(2 * every)
	if n := in.count(first); n != 0 {
		t.Fatalf("%d ticks of a schedule that ticks once a day", n)
	}

	var updated scheduleAnswer
	in.api(http.StatusOK, http.MethodPut, path, body(int(every/time.Second), second), &updated)
	if updated.Name != name || updated.EverySeconds != int(every/time.Second) || updated.Ref.Function != second || !updated.Enabled || updated.CreatedAtMS != created.CreatedAtMS {
		t.Fatalf("the update answered %+v; the schedule was created as %+v", updated, created)
	}
	in.eventually("ticking by the new rule", func() error {
		if n := in.count(second); n < 2 {
			return fmt.Errorf("%d ticks since the update", n)
		}
		return nil
	})
	// From here on, a tick for every slot of the new rule. The slot at either
	// end of the measurement may fall on either side of it.
	const slots = 4
	before := in.count(second)
	time.Sleep(slots * every)
	if n := in.count(second) - before; n < slots-1 || n > slots+1 {
		t.Fatalf("%d ticks in %d slots of %v", n, slots, every)
	}
	if n := in.count(first); n != 0 {
		t.Fatalf("%d ticks ran the function the schedule was moved away from", n)
	}
	var read scheduleAnswer
	in.api(http.StatusOK, http.MethodGet, path, nil, &read)
	if read != updated {
		t.Fatalf("the schedule reads %+v after an update that answered %+v", read, updated)
	}

	// Back to once a day: the slots that were due before the change may still
	// arrive, and no new one does.
	in.api(http.StatusOK, http.MethodPut, path, body(86400, second), nil)
	time.Sleep(every + 2*time.Second)
	settled := in.count(second)
	time.Sleep(3 * every)
	if n := in.count(second); n != settled {
		t.Fatalf("%d more ticks after the schedule went back to once a day", n-settled)
	}

	missing := "/namespaces/default/schedules/none_" + suffix
	in.api(http.StatusNotFound, http.MethodPut, missing, body(86400, first), nil)
	in.api(http.StatusNotFound, http.MethodGet, missing, nil, nil)
	in.api(http.StatusNoContent, http.MethodDelete, path, nil, nil)
}

// A function that runs longer than the lease of its message on the queue
// runs once: the lease is renewed while the function runs. Only with
// SOUS_STACK_LONG, because it takes 400 s.
func TestALongFunctionRunsOnce(t *testing.T) {
	if os.Getenv("SOUS_STACK_LONG") == "" {
		t.Skip("takes 400 s; set SOUS_STACK_LONG=1")
	}
	in := install(t)
	name := fmt.Sprintf("long_%d", time.Now().UnixNano())
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	in.publishWith(name, busyFor(400_000, "e2e:"+name), "prod", 600_000)
	var queued struct {
		ID string `json:"activation_id"`
	}
	in.api(http.StatusAccepted, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{
		"mode": "async", "ref": map[string]any{"alias": "prod"}, "event": map[string]any{},
	}, &queued)
	deadline := time.Now().Add(8 * time.Minute)
	var record activation
	for record.Status != "success" {
		if time.Now().After(deadline) {
			t.Fatalf("after 8 minutes the activation is %+v", record)
		}
		time.Sleep(5 * time.Second)
		status, _, answer := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+queued.ID, nil, nil)
		if status == http.StatusOK {
			_ = json.Unmarshal(answer, &record)
		}
		if record.Status == "error" || record.Status == "timeout" {
			t.Fatalf("the long function ended as %s: %s", record.Status, answer)
		}
	}
	// Long enough for a second delivery to have shown, had the lease lapsed.
	time.Sleep(70 * time.Second)
	if n := in.count(name); n != 1 {
		t.Fatalf("the function ran %d times", n)
	}
}
