//go:build stack && cadence

package stack

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// statusFlow keeps its stage in a variable that its query handlers read. It
// waits for the signal step or a timer of an hour, whichever comes first,
// then for the signal finish, and completes with its stage.
const statusFlow = `export default async function(input, ctx) {
  let stage = "started";
  cs.workflow.setQueryHandler("stage", () => stage);
  cs.workflow.setQueryHandler("echo", (args) => ({ args, stage }));
  cs.workflow.setQueryHandler("broken", () => { throw new Error("the handler broke") });
  const deadline = cs.workflow.sleep(3600 * 1000).then(() => ({ by: "the deadline" }));
  const step = await Promise.race([cs.workflow.waitForSignal("step"), deadline]);
  stage = "stepped by " + step.by;
  const finish = await cs.workflow.waitForSignal("finish");
  stage = "finished by " + finish.by;
  return { stage };
}`

// query asks a run a query, with args as JSON (none when nil), at a
// consistency level, and returns the answer or the error of the frontend.
func (c *cadenceTest) query(run *apiv1.WorkflowExecution, queryType string, args any, level apiv1.QueryConsistencyLevel) ([]byte, error) {
	var input *apiv1.Payload
	if args != nil {
		raw, err := json.Marshal(args)
		if err != nil {
			return nil, err
		}
		input = &apiv1.Payload{Data: raw}
	}
	resp, err := call(3*time.Minute, func(ctx context.Context) (*apiv1.QueryWorkflowResponse, error) {
		return c.workflow.QueryWorkflow(ctx, &apiv1.QueryWorkflowRequest{
			Domain: testDomain, WorkflowExecution: run, QueryConsistencyLevel: level,
			Query: &apiv1.WorkflowQuery{QueryType: queryType, QueryArgs: input},
		})
	})
	if err != nil {
		return nil, err
	}
	return resp.GetQueryResult().GetData(), nil
}

// answer asks a run a query, at the default consistency, and decodes its
// answer, or fails the test when it has none.
func (c *cadenceTest) answer(run *apiv1.WorkflowExecution, queryType string, args any) any {
	c.t.Helper()
	raw, err := c.query(run, queryType, args, apiv1.QueryConsistencyLevel_QUERY_CONSISTENCY_LEVEL_INVALID)
	if err != nil {
		c.t.Fatalf("query %s: %v", queryType, err)
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		c.t.Fatalf("the answer to %s, %q, is not JSON: %v", queryType, raw, err)
	}
	return v
}

// unbind deletes a worker binding of the test domain.
func (in *installation) unbind(name string) {
	in.t.Helper()
	if status, _, answer := in.request(http.MethodDelete, in.control+"/v1/tenants/"+in.tenant+"/namespaces/default/cadence/workers/"+name, nil, nil); status != http.StatusNoContent {
		in.t.Fatalf("delete the binding %s: %d %s", name, status, answer)
	}
}

func decisionCompleted(ev *apiv1.HistoryEvent) bool {
	return ev.GetDecisionTaskCompletedEventAttributes() != nil
}

// A Sous workflow answers queries on Cadence, with the handlers it set: on an
// open run and on a closed one, with the arguments of the query, and with a
// failure that says why when its handler throws or it has none for the type.
// It answers __stack_trace with what it waits for. A query that must see
// every event before it waits for the decision task of the run, which
// answers it.
func TestCadenceAnswersQueries(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, tasklist, binding := unique("cad-status"), unique("status"), unique("w-status")
	in.publishCadence(flow, statusFlow, "workflow", 5_000)
	in.bind(binding, tasklist, "workflow", map[string]string{"StatusFlow": flow})

	run := c.start("StatusFlow", tasklist, nil)
	t.Cleanup(func() { c.terminate(run) })
	c.awaitHistory(run, "the first decision", decisionCompleted)

	// Query tasks, which the frontend hands to the poller at once.
	if got := c.answer(run, "stage", nil); got != "started" {
		t.Fatalf("stage answered %v", got)
	}
	want := map[string]any{"args": map[string]any{"n": float64(1)}, "stage": "started"}
	if got := c.answer(run, "echo", map[string]any{"n": 1}); !reflect.DeepEqual(got, want) {
		t.Fatalf("echo answered %v, want %v", got, want)
	}
	for queryType, want := range map[string]string{
		"broken": `query "broken" failed: Error: the handler broke`,
		"nope":   `unknown query type "nope"; the workflow answers __stack_trace, broken, echo, stage`,
	} {
		if raw, err := c.query(run, queryType, nil, apiv1.QueryConsistencyLevel_QUERY_CONSISTENCY_LEVEL_INVALID); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("query %s = %q, %v; want a failure that says %q", queryType, raw, err, want)
		}
	}
	if got := c.answer(run, "__stack_trace", nil); got != "signal step\ntimer timer-0" {
		t.Fatalf("the stack trace is %q", got)
	}

	// A strongly consistent query, while a decision task is pending, waits
	// for it. With no poller for the task list, it waits.
	in.unbind(binding)
	c.eventually("a decision task that no poller takes", 3*time.Minute, func() error {
		c.signal(run, "ping", nil)
		time.Sleep(5 * time.Second)
		events := c.history(run)
		if last := events[len(events)-1]; last.GetDecisionTaskScheduledEventAttributes() == nil {
			return errNotYet
		}
		return nil
	})
	c.signal(run, "step", map[string]string{"by": "ana"})
	type answered struct {
		raw []byte
		err error
	}
	strong := make(chan answered, 1)
	go func() {
		raw, err := c.query(run, "stage", nil, apiv1.QueryConsistencyLevel_QUERY_CONSISTENCY_LEVEL_STRONG)
		strong <- answered{raw, err}
	}()
	select {
	case got := <-strong:
		t.Fatalf("the strong query was answered with no poller for the run: %q, %v", got.raw, got.err)
	case <-time.After(5 * time.Second):
	}
	// Cadence hands the query with the decision task. The test takes the
	// task itself, to see the query, and fails it, so that Cadence tries
	// the decision again, with the query, once the poller polls again.
	queries := c.failUntilQueried(tasklist)
	if len(queries) != 1 {
		t.Fatalf("the decision task came with the queries %v, want the strong query alone", queries)
	}
	for _, q := range queries {
		if q.GetQueryType() != "stage" {
			t.Fatalf("the decision task came with the query %v", q)
		}
	}
	in.bind(binding, tasklist, "workflow", map[string]string{"StatusFlow": flow})
	select {
	case got := <-strong:
		if got.err != nil || string(got.raw) != `"stepped by ana"` {
			t.Fatalf("the strong query was answered %q, %v; want the stage after the signal", got.raw, got.err)
		}
	case <-time.After(4 * time.Minute):
		t.Fatal("the strong query was not answered")
	}

	// A closed run is queried as an open one.
	c.signal(run, "finish", map[string]string{"by": "bob"})
	events := c.awaitClosed(run)
	if done := events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes(); done == nil || string(done.GetResult().GetData()) != `{"stage":"finished by bob"}` {
		t.Fatalf("the run ended with %v", events[len(events)-1])
	}
	if got := c.answer(run, "stage", nil); got != "finished by bob" {
		t.Fatalf("stage of the closed run answered %v", got)
	}
	if got := c.answer(run, "__stack_trace", nil); got != "" {
		t.Fatalf("the closed run waits for %q", got)
	}
	// No query failed a decision task: the one failure is the test's (Cadence
	// records the first failure of a decision task alone).
	failures := 0
	for _, ev := range events {
		if ev.GetDecisionTaskFailedEventAttributes() != nil {
			failures++
		}
	}
	if failures != 1 {
		t.Fatalf("the history has %d failed decisions, want the one the test failed", failures)
	}
}

// failUntilQueried takes the decision tasks of tasklist, as a worker of the
// test, until one comes with queries, five at most, and fails each, so that
// Cadence tries the decision again, with the queries it holds. It returns the
// queries the last task came with.
func (c *cadenceTest) failUntilQueried(tasklist string) map[string]*apiv1.WorkflowQuery {
	c.t.Helper()
	var queries map[string]*apiv1.WorkflowQuery
	for failed := 0; failed < 5 && len(queries) == 0; failed++ {
		var task *apiv1.PollForDecisionTaskResponse
		c.eventually("a decision task on "+tasklist, 3*time.Minute, func() error {
			resp, err := call(70*time.Second, func(ctx context.Context) (*apiv1.PollForDecisionTaskResponse, error) {
				return c.worker.PollForDecisionTask(ctx, &apiv1.PollForDecisionTaskRequest{Domain: testDomain, TaskList: &apiv1.TaskList{Name: tasklist}, Identity: "sous-test"})
			})
			if err != nil {
				return err
			}
			if len(resp.GetTaskToken()) == 0 {
				return errNotYet
			}
			task = resp
			return nil
		})
		if task.GetQuery() != nil {
			c.t.Fatalf("a query task came instead of a decision task: %v", task.GetQuery())
		}
		queries = task.GetQueries()
		if _, err := call(10*time.Second, func(ctx context.Context) (*apiv1.RespondDecisionTaskFailedResponse, error) {
			return c.worker.RespondDecisionTaskFailed(ctx, &apiv1.RespondDecisionTaskFailedRequest{
				TaskToken: task.GetTaskToken(), Identity: "sous-test",
				Cause: apiv1.DecisionTaskFailedCause_DECISION_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
			})
		}); err != nil {
			c.t.Fatalf("fail the decision task: %v", err)
		}
	}
	return queries
}

// The two versions of the workflow of the pinning test. Both wait for a timer
// of an hour, which the signal wake cuts short so that the test need not wait
// for it, and complete with the name of their version; the second records a
// value first, a decision the first does not make.
const (
	pinnedFlowV1 = `export default async function(input, ctx) {
  await Promise.race([cs.workflow.sleep(3600 * 1000), cs.workflow.waitForSignal("wake")]);
  return { version: "v1" };
}`
	pinnedFlowV2 = `export default async function(input, ctx) {
  const version = cs.workflow.sideEffect(() => "v2");
  await Promise.race([cs.workflow.sleep(3600 * 1000), cs.workflow.waitForSignal("wake")]);
  return { version };
}`
)

// publishCadenceVersion publishes a new version of a workflow function that
// publishCadence created, with the manifest and the configuration
// publishCadence gives it, under the alias prod, and returns its number.
func (in *installation) publishCadenceVersion(name, source string, timeoutMS int) int64 {
	in.t.Helper()
	manifest := fmt.Sprintf(`{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":%d,"memoryMb":64,"maxConcurrency":4},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}},"cadence":{"kind":"workflow"}}`, timeoutMS)
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"function.js": encode(source), "manifest.json": encode(manifest)},
	}, &draft)
	var version struct {
		Version int64 `json:"version"`
	}
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": "prod",
		"config": map[string]any{"timeout_ms": timeoutMS, "max_concurrency": 4, "authz": map[string]any{
			"invoke_cadence_roles": []string{"role:cadence"},
		}},
	}, &version)
	return version.Version
}

// pinOf is the version the SousVersion marker of a history names, or fails
// the test when the history has none.
func pinOf(t *testing.T, events []*apiv1.HistoryEvent) map[string]any {
	t.Helper()
	for _, ev := range events {
		if marker := ev.GetMarkerRecordedEventAttributes(); marker != nil && marker.GetMarkerName() == "SousVersion" {
			var pin map[string]any
			if err := json.Unmarshal(marker.GetDetails().GetData(), &pin); err != nil {
				t.Fatal(err)
			}
			return pin
		}
	}
	t.Fatalf("the history has no SousVersion marker")
	return nil
}

// A run keeps the version it started with: a run that waits on a timer while
// a version that decides differently is published under the alias completes
// as its first version does, and a run started after takes the new version.
func TestCadenceRunsARunWithTheVersionItStartedWith(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, tasklist := unique("cad-pinned"), unique("pinned")
	in.publishCadence(flow, pinnedFlowV1, "workflow", 5_000)
	in.bind(unique("w-pinned"), tasklist, "workflow", map[string]string{"PinnedFlow": flow})

	first := c.start("PinnedFlow", tasklist, nil)
	t.Cleanup(func() { c.terminate(first) })
	c.awaitHistory(first, "the timer of the first run", func(ev *apiv1.HistoryEvent) bool { return ev.GetTimerStartedEventAttributes() != nil })
	if v := in.publishCadenceVersion(flow, pinnedFlowV2, 5_000); v != 2 {
		t.Fatalf("the new version is %d, want 2", v)
	}
	second := c.start("PinnedFlow", tasklist, nil)
	t.Cleanup(func() { c.terminate(second) })
	c.awaitHistory(second, "the timer of the second run", func(ev *apiv1.HistoryEvent) bool { return ev.GetTimerStartedEventAttributes() != nil })

	for _, tc := range []struct {
		run     *apiv1.WorkflowExecution
		version float64
		result  string
	}{
		{first, 1, `{"version":"v1"}`},
		{second, 2, `{"version":"v2"}`},
	} {
		c.signal(tc.run, "wake", nil)
		events := c.awaitClosed(tc.run)
		last := events[len(events)-1]
		if done := last.GetWorkflowExecutionCompletedEventAttributes(); done == nil || string(done.GetResult().GetData()) != tc.result {
			t.Fatalf("the run started with version %v ended with %s %v, want completed with %s", tc.version, eventName(last), last, tc.result)
		}
		if pin := pinOf(t, events); pin["function"] != flow || pin["version"] != tc.version {
			t.Fatalf("the run is pinned to %v, want version %v of %s", pin, tc.version, flow)
		}
		for _, ev := range events {
			if ev.GetDecisionTaskFailedEventAttributes() != nil {
				t.Fatalf("a decision of the run started with version %v failed: %v", tc.version, ev)
			}
		}
	}
}
