//go:build stack

package stack

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/scheduler"
)

// subscriptionRefresh is how often the invoker of refreshingSubscriptions
// reconciles its consumers with the stored subscriptions.
const subscriptionRefresh = time.Second

// refreshingSubscriptions has the invoker reconcile its subscription
// consumers every second instead of every ten, so that a change of a
// subscription shows within the time of a test.
func refreshingSubscriptions(in *installation, config string) string {
	const old = "    refresh_seconds: 10\n"
	if !strings.Contains(config, old) {
		in.t.Fatal("the configuration has no refresh of the subscriptions")
	}
	return strings.Replace(config, old, fmt.Sprintf("    refresh_seconds: %d\n", int(subscriptionRefresh/time.Second)), 1)
}

// publishing is a function that publishes {id} to topic through codeQ.
func publishing(topic string) string {
	return fmt.Sprintf(`export default async function(event, ctx){
  cs.codeq.publish(%q, { id: event.id });
  return { statusCode: 200, body: "sent" };
}`, topic)
}

// recording is a function that writes its name under prefix+id for each
// message it gets, and reads that back for {read: id}.
func recording(prefix, name string) string {
	return fmt.Sprintf(`export default async function(event, ctx){
  if (event && event.read) return { statusCode: 200, body: String(cs.kv.get(%q + event.read) || "") };
  cs.kv.set(%q + event.id, %q);
  return { statusCode: 200, body: ctx.trigger.type };
}`, prefix, prefix, name)
}

// invoke runs a function of the installation now and returns the body it
// answered.
func (in *installation) invoke(name string, event any) string {
	in.t.Helper()
	var got struct {
		Status string `json:"status"`
		Result struct {
			Body string `json:"body"`
		} `json:"result"`
	}
	in.api(http.StatusOK, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": event}, &got)
	if got.Status != "success" {
		in.t.Fatalf("%s did not run: %+v", name, got)
	}
	return got.Result.Body
}

// subscriptionAnswer is what the routes of a subscription answer.
type subscriptionAnswer struct {
	Name  string `json:"name"`
	Topic string `json:"topic"`
	Ref   struct {
		Function string `json:"function"`
	} `json:"ref"`
	Enabled bool `json:"enabled"`
}

// A subscription follows what is done to it, on the real codeQ and CefasDB:
// a function publishes to a topic and the subscription runs another function
// for each message; pointed at a third function, the subscription runs that
// one; disabled, it runs nothing and the messages wait on the topic; enabled
// again, it runs the waiting message. The list pages through it, and the
// delete answers 204.
func TestASubscriptionFollowsItsChangesOnTheRealQueue(t *testing.T) {
	in := install(t, refreshingSubscriptions)
	suffix := fmt.Sprint(time.Now().UnixNano())
	topic, prefix := "e2e.sub"+suffix, "e2e:by:"+suffix+":"
	producer, first, second := "producer_"+suffix, "first_"+suffix, "second_"+suffix
	in.create(producer, publishing(topic))
	in.create(first, recording(prefix, "first"))
	in.create(second, recording(prefix, "second"))
	sub := "sub_" + suffix
	path := "/namespaces/default/subscriptions/" + sub
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/subscriptions", map[string]any{
		"name": sub, "topic": topic, "ref": map[string]any{"function": first, "alias": "prod"},
	}, nil)

	// send has the producer publish a message; handledBy waits for a
	// function to have run for it and says which.
	send := func(id string) {
		if body := in.invoke(producer, map[string]any{"id": id}); body != "sent" {
			t.Fatalf("the producer answered %q", body)
		}
	}
	readBy := func(id string) string { return in.invoke(first, map[string]any{"read": id}) }
	handledBy := func(id string) string {
		var by string
		in.eventually("a function ran for message "+id, func() error {
			if by = readBy(id); by == "" {
				return fmt.Errorf("no function ran for %s", id)
			}
			return nil
		})
		return by
	}

	send("m1")
	if by := handledBy("m1"); by != "first" {
		t.Fatalf("the message was handled by %s, want first", by)
	}

	// Pointed at the third function, the subscription runs it from the
	// invoker's next refresh on. A message sent before that may still reach
	// the old one; from the first the new one handles, every message does.
	var updated subscriptionAnswer
	in.api(http.StatusOK, http.MethodPut, path, map[string]any{"topic": topic, "ref": map[string]any{"function": second, "alias": "prod"}}, &updated)
	if updated.Ref.Function != second || !updated.Enabled || updated.Topic != topic {
		t.Fatalf("the update answered %+v", updated)
	}
	deadline := time.Now().Add(30 * time.Second)
	for i := 0; ; i++ {
		id := fmt.Sprintf("u%d", i)
		send(id)
		if handledBy(id) == "second" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("after 30s the subscription still runs the function it was moved away from")
		}
	}
	for i := range 3 {
		id := fmt.Sprintf("after%d", i)
		send(id)
		if by := handledBy(id); by != "second" {
			t.Fatalf("message %s after the move was handled by %s", id, by)
		}
	}

	// Disabled, the subscription runs nothing once the invoker stopped its
	// consumer; the message waits on the topic.
	var disabled subscriptionAnswer
	in.api(http.StatusOK, http.MethodPost, path+":disable", nil, &disabled)
	if disabled.Enabled {
		t.Fatalf(":disable answered %+v", disabled)
	}
	// The refresh, and the claim that the consumer waits for (two seconds).
	time.Sleep(3*subscriptionRefresh + 2*time.Second)
	send("held")
	time.Sleep(5 * time.Second)
	if by := readBy("held"); by != "" {
		t.Fatalf("the disabled subscription ran %s for a message", by)
	}

	// Enabled again, it runs the message that waited.
	var enabled subscriptionAnswer
	in.api(http.StatusOK, http.MethodPost, path+":enable", nil, &enabled)
	if !enabled.Enabled || enabled.Ref.Function != second {
		t.Fatalf(":enable answered %+v", enabled)
	}
	if by := handledBy("held"); by != "second" {
		t.Fatalf("the message that waited was handled by %s, want second", by)
	}

	// The list pages through the namespace and finds the subscription as
	// it is now.
	var found subscriptionAnswer
	cursor := ""
	for pages := 0; found.Name == ""; pages++ {
		var page struct {
			Items      []subscriptionAnswer `json:"items"`
			NextCursor string               `json:"next_cursor"`
		}
		in.api(http.StatusOK, http.MethodGet, "/namespaces/default/subscriptions?limit=1&cursor="+cursor, nil, &page)
		if len(page.Items) > 1 {
			t.Fatalf("a page of one holds %d", len(page.Items))
		}
		for _, item := range page.Items {
			if item.Name == sub {
				found = item
			}
		}
		if page.NextCursor == "" || pages > 1000 {
			break
		}
		cursor = page.NextCursor
	}
	if found.Ref.Function != second || !found.Enabled {
		t.Fatalf("the list holds %+v", found)
	}

	in.api(http.StatusNoContent, http.MethodDelete, path, nil, nil)
	in.api(http.StatusNotFound, http.MethodGet, path, nil, nil)
}

// codeqTokenOf exchanges the API key that the variable name holds for a
// codeQ token at the real Tikti.
func codeqTokenOf(t *testing.T, name string) string {
	t.Helper()
	form := url.Values{"grant_type": {"client_credentials"}, "client_secret": {stackEnv(t, name)}}
	resp, err := http.PostForm(stackEnv(t, "SOUS_STACK_TIKTI_URL")+"/v1/oauth2/token", form)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || out.AccessToken == "" {
		t.Fatalf("Tikti gave no token for the codeQ key in %s (%d, %v)", name, resp.StatusCode, err)
	}
	return out.AccessToken
}

// queuedTask is a task of the installation's queues as codeQ answers it.
type queuedTask struct {
	Status    string `json:"status"`
	Location  string `json:"lastKnownLocation"`
	Attempts  int    `json:"attempts"`
	Deferrals int    `json:"deferrals"`
	Error     string `json:"error"`
}

// invokeAsync queues an invocation of a function and returns its activation.
func (in *installation) invokeAsync(name string, event any) string {
	in.t.Helper()
	var queued struct {
		ID string `json:"activation_id"`
	}
	in.api(http.StatusAccepted, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{
		"mode": "async", "ref": map[string]any{"alias": "prod"}, "event": event,
	}, &queued)
	return queued.ID
}

// taskOf waits until the activation has the status wanted and returns the
// task of its invocation on the installation's queue, read from codeQ with
// the installation's own key: the ID of the task is the request ID.
func (in *installation) taskOf(platformToken, activationID, status string) (string, queuedTask) {
	in.t.Helper()
	var record struct {
		Status    string `json:"status"`
		RequestID string `json:"request_id"`
	}
	in.eventually("activation "+activationID+" ended with "+status, func() error {
		code, _, answer := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+activationID, nil, nil)
		record.Status, record.RequestID = "", ""
		_ = json.Unmarshal(answer, &record)
		if code != http.StatusOK || record.Status != status || record.RequestID == "" {
			return fmt.Errorf("%d %s", code, answer)
		}
		return nil
	})
	var task queuedTask
	in.eventually("task "+record.RequestID+" settled on codeQ", func() error {
		code, answer := codeq(in.t, platformToken, http.MethodGet, "/tasks/"+record.RequestID, nil)
		task = queuedTask{}
		if err := json.Unmarshal(answer, &task); err != nil || code != http.StatusOK {
			return fmt.Errorf("%d %s", code, answer)
		}
		if task.Status != "COMPLETED" && task.Status != "FAILED" {
			return fmt.Errorf("the task is %s", task.Status)
		}
		return nil
	})
	return record.RequestID, task
}

// oneAtATime publishes a function that runs once at a time in an invoker,
// keeps it busy for ms milliseconds and counts its runs.
func (in *installation) oneAtATime(name string, ms int) {
	in.t.Helper()
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	manifest := `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":20000,"memoryMb":64,"maxConcurrency":1},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del","incr"]},"codeq":{"publishTopics":["e2e.*"]},"http":{"allowHosts":[],"timeoutMs":1000}}}`
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"function.js": encode(busyFor(ms, "e2e:"+name)), "manifest.json": encode(manifest)},
	}, &draft)
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": "prod",
		"config": map[string]any{"timeout_ms": 20000, "max_concurrency": 1, "authz": map[string]any{
			"invoke_http_roles": []string{"cs:function:invoke:http", "cs:function:invoke:api"},
		}},
	}, nil)
}

// Queued work that finds its function at max_concurrency goes back to the
// real codeQ and runs when there is room. Going back is not a delivery that
// codeQ counts: the task of each invocation was delivered once when it ran,
// and codeQ knows of the one that went back how often it did.
func TestQueuedWorkWithoutRoomDoesNotUseUpADelivery(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("single_%d", time.Now().UnixNano())
	in.oneAtATime(name, 2500)

	first, second := in.invokeAsync(name, map[string]any{}), in.invokeAsync(name, map[string]any{})
	platform := codeqTokenOf(t, "SOUS_STACK_PLATFORM_CREDENTIAL")
	deferrals := 0
	for _, id := range []string{first, second} {
		request, task := in.taskOf(platform, id, "success")
		if task.Status != "COMPLETED" || task.Attempts != 1 {
			t.Errorf("task %s of activation %s ended as %+v, want it completed at its first delivery", request, id, task)
		}
		deferrals += task.Deferrals
	}
	if deferrals == 0 {
		t.Error("neither invocation went back to the queue for lack of room, or codeQ does not know that one did")
	}
	if n := in.count(name); n != 2 {
		t.Fatalf("the function ran %d times, want 2", n)
	}
}

// codeQ takes a task only under a topic whose name it accepts. A function
// that publishes to another one fails, and its failure says why in codeQ's
// words: nothing else tells the tenant what is wrong with the topic.
func TestAPublishThatCodeQRefusesSaysWhy(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("sender_%d", time.Now().UnixNano())
	in.create(name, publishing("e2e.orders/new"))
	var got struct {
		Status string `json:"status"`
		Error  struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	status, _, answer := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(name)+":invoke",
		map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{"id": "1"}}, nil)
	if err := json.Unmarshal(answer, &got); err != nil || status != http.StatusOK {
		t.Fatalf("the invocation answered %d %s", status, answer)
	}
	if got.Status != "error" || !strings.Contains(string(answer), "CS_CODEQ_PUBLISH_FAILED") || !strings.Contains(string(answer), "codeQ refused it: invalid 'command'") {
		t.Fatalf("the function that published to a topic codeQ does not take ended as %s", answer)
	}
}

// An invocation that failed for good is a dead letter on codeQ, which an
// administrator of the installation's tenant can requeue. codeQ delivers the
// task again as a first delivery, and keeps on the task how its earlier
// deliveries ended: Sous reads there that the task was answered as failed
// and came again, and runs the work again. Here the function fails once and
// then succeeds, so the requeued task ends completed.
func TestARequeuedDeadLetterRunsItsWorkAgain(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("flaky_%d", time.Now().UnixNano())
	counter := "e2e:" + name
	in.create(name, fmt.Sprintf(`export default async function(event, ctx){
  if (event && event.read) return { statusCode: 200, body: String(cs.kv.get(%q) || 0) };
  if (cs.kv.incr(%q) === 1) throw new Error("it fails the first time");
  return { statusCode: 200, body: "it ran again" };
}`, counter, counter))

	id := in.invokeAsync(name, map[string]any{})
	platform, admin := codeqTokenOf(t, "SOUS_STACK_PLATFORM_CREDENTIAL"), codeqTokenOf(t, "SOUS_STACK_PLATFORM_ADMIN_CREDENTIAL")
	request, task := in.taskOf(platform, id, "error")
	if task.Status != "FAILED" || task.Location != "DLQ_SET" || task.Attempts != 1 {
		t.Fatalf("the task of the failed invocation is %+v, want a dead letter after one delivery", task)
	}

	status, answer := codeq(t, admin, http.MethodPost, "/admin/tasks/"+request+"/requeue", nil)
	var requeued queuedTask
	if err := json.Unmarshal(answer, &requeued); err != nil || status != http.StatusOK || requeued.Status != "PENDING" || requeued.Attempts != 0 {
		t.Fatalf("codeQ answered the requeue with %d %s", status, answer)
	}
	in.eventually("the requeued task is answered", func() error {
		code, raw := codeq(t, platform, http.MethodGet, "/tasks/"+request, nil)
		task = queuedTask{}
		if err := json.Unmarshal(raw, &task); err != nil || code != http.StatusOK || (task.Status != "COMPLETED" && task.Status != "FAILED") {
			return fmt.Errorf("%d %s", code, raw)
		}
		return nil
	})
	if task.Status != "COMPLETED" || task.Attempts != 1 {
		t.Fatalf("after the requeue the task is %+v, want it completed at its first delivery", task)
	}
	if n := in.count(name); n != 2 {
		t.Fatalf("the function ran %d times, want 2: once for the invocation and once for the requeue", n)
	}
	// The second run is an attempt of the same invocation, listed under it.
	var answered struct {
		Tree struct {
			Status   string `json:"status"`
			Children []struct {
				ActivationID string `json:"activation_id"`
				Status       string `json:"status"`
			} `json:"children"`
		} `json:"tree"`
	}
	code, _, raw := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+id+"/tree", nil, nil)
	if err := json.Unmarshal(raw, &answered); err != nil || code != http.StatusOK || answered.Tree.Status != "error" ||
		len(answered.Tree.Children) != 1 || answered.Tree.Children[0].Status != "success" || answered.Tree.Children[0].ActivationID == id {
		t.Fatalf("the tree of the invocation: %d %s, want the failed run with the run after the requeue under it", code, raw)
	}

	// A completed task is no dead letter: codeQ requeues it no more, and the
	// function does not run a third time.
	if status, answer := codeq(t, admin, http.MethodPost, "/admin/tasks/"+request+"/requeue", nil); status != http.StatusConflict {
		t.Fatalf("codeQ answered the requeue of a completed task with %d %s, want 409", status, answer)
	}
}

// A dead letter whose function fails again after the requeue is a dead
// letter again, and nothing runs for it until it is requeued once more.
func TestARequeuedDeadLetterThatFailsAgainIsADeadLetterAgain(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("broken_%d", time.Now().UnixNano())
	counter := "e2e:" + name
	in.create(name, fmt.Sprintf(`export default async function(event, ctx){
  if (event && event.read) return { statusCode: 200, body: String(cs.kv.get(%q) || 0) };
  cs.kv.incr(%q);
  throw new Error("it always fails");
}`, counter, counter))

	id := in.invokeAsync(name, map[string]any{})
	platform, admin := codeqTokenOf(t, "SOUS_STACK_PLATFORM_CREDENTIAL"), codeqTokenOf(t, "SOUS_STACK_PLATFORM_ADMIN_CREDENTIAL")
	request, task := in.taskOf(platform, id, "error")
	if task.Status != "FAILED" || task.Location != "DLQ_SET" {
		t.Fatalf("the task of the failed invocation is %+v, want a dead letter", task)
	}
	for requeue := 1; requeue <= 2; requeue++ {
		if status, answer := codeq(t, admin, http.MethodPost, "/admin/tasks/"+request+"/requeue", nil); status != http.StatusOK {
			t.Fatalf("codeQ answered requeue %d with %d %s", requeue, status, answer)
		}
		want := 1 + requeue
		in.eventually(fmt.Sprintf("the function has run %d times", want), func() error {
			if n := in.count(name); n != want {
				return fmt.Errorf("%d runs", n)
			}
			return nil
		})
		in.eventually("the requeued task is a dead letter again", func() error {
			code, raw := codeq(t, platform, http.MethodGet, "/tasks/"+request, nil)
			task = queuedTask{}
			if err := json.Unmarshal(raw, &task); err != nil || code != http.StatusOK || task.Status != "FAILED" || task.Location != "DLQ_SET" {
				return fmt.Errorf("%d %s", code, raw)
			}
			return nil
		})
	}
	if n := in.count(name); n != 3 {
		t.Fatalf("the function ran %d times, want 3: once for the invocation and once for each requeue", n)
	}
}

// A schedule that the version of Sous before codeQ v0.6 registered may have
// each of its ticks delivered 100 times, which is what that version asked
// for. The reconciliation of the control plane, which runs when it starts and
// then every minute, brings such a schedule to the deliveries Sous asks for
// now, and leaves its next slot where it was.
func TestTheReconciliationBringsAScheduleToTheCurrentDeliveries(t *testing.T) {
	in := install(t)
	suffix := fmt.Sprint(time.Now().UnixNano())
	function, name := "daily_"+suffix, "old_"+suffix
	in.create(function, ticking("e2e:"+function))
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/schedules", map[string]any{
		"name": name, "every_seconds": 86400, "overlap_policy": "skip", "ref": map[string]any{"function": function, "alias": "prod"},
	}, nil)
	in.deleteLater("/namespaces/default/schedules/" + name)

	// The schedule as codeQ holds it, read and written with the installation's
	// own key, under the name Sous gave it there.
	platform := codeqTokenOf(t, "SOUS_STACK_PLATFORM_CREDENTIAL")
	rule := "/admin/schedules/" + scheduler.QueueName(in.tenant, "default", name)
	type held struct {
		Spec      map[string]any `json:"spec"`
		NextRunAt string         `json:"nextRunAt"`
	}
	read := func() held {
		t.Helper()
		status, answer := codeq(t, platform, http.MethodGet, rule, nil)
		var h held
		if err := json.Unmarshal(answer, &h); err != nil || status != http.StatusOK {
			t.Fatalf("codeQ answered the read of the schedule with %d %s", status, answer)
		}
		return h
	}
	registered := read()
	current, _ := registered.Spec["maxAttempts"].(float64)
	if current < 1 || current >= 100 {
		t.Fatalf("Sous registered the schedule as %+v, want it with the deliveries it asks for now", registered.Spec)
	}

	// As the older version registered it.
	registered.Spec["maxAttempts"] = 100
	if status, answer := codeq(t, platform, http.MethodPut, rule, registered.Spec); status != http.StatusOK {
		t.Fatalf("codeQ did not take the schedule with 100 attempts: %d %s", status, answer)
	}
	old := read()
	if old.Spec["maxAttempts"] != float64(100) {
		t.Fatalf("codeQ holds the schedule as %+v, want it with 100 attempts", old.Spec)
	}

	in.kill()
	in.start()
	in.eventually("brought to the current deliveries", func() error {
		if now := read(); now.Spec["maxAttempts"] != current {
			return fmt.Errorf("codeQ holds the schedule with %v attempts, want %v", now.Spec["maxAttempts"], current)
		}
		return nil
	})
	if now := read(); now.NextRunAt != old.NextRunAt || now.Spec["cron"] != old.Spec["cron"] {
		t.Fatalf("the schedule was moved: it is %+v and was %+v", now, old)
	}
}
