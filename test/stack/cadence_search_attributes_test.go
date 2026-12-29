//go:build stack && cadence

package stack

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// The tests of this file run Sous on a real Cadence with search attributes:
// functions that start workflows with them and read them in a description,
// and Sous workflows that read and set those of their run, give them to a
// child, and keep them when they continue as new. They use the attributes a
// Cadence cluster registers by default (CustomKeywordField and the names
// beside it).

// startTagged starts a workflow as start does, with search attributes, each
// value as JSON, and terminates the current run of its workflow ID when the
// test ends.
func (c *cadenceTest) startTagged(workflowType, tasklist string, input any, attributes map[string]string) *apiv1.WorkflowExecution {
	c.t.Helper()
	raw, err := json.Marshal(input)
	if err != nil {
		c.t.Fatal(err)
	}
	indexed := &apiv1.SearchAttributes{IndexedFields: map[string]*apiv1.Payload{}}
	for name, value := range attributes {
		indexed.IndexedFields[name] = &apiv1.Payload{Data: []byte(value)}
	}
	run := &apiv1.WorkflowExecution{WorkflowId: unique(workflowType)}
	requestID := uuid.NewString()
	c.eventually("the workflow "+workflowType+" started", time.Minute, func() error {
		resp, err := call(10*time.Second, func(ctx context.Context) (*apiv1.StartWorkflowExecutionResponse, error) {
			return c.workflow.StartWorkflowExecution(ctx, &apiv1.StartWorkflowExecutionRequest{
				Domain: testDomain, WorkflowId: run.WorkflowId, WorkflowType: &apiv1.WorkflowType{Name: workflowType},
				TaskList: &apiv1.TaskList{Name: tasklist}, Input: &apiv1.Payload{Data: raw},
				ExecutionStartToCloseTimeout: durationpb.New(5 * time.Minute), TaskStartToCloseTimeout: durationpb.New(10 * time.Second),
				Identity: "sous-test", RequestId: requestID, SearchAttributes: indexed,
			})
		})
		if err == nil {
			run.RunId = resp.GetRunId()
		}
		return err
	})
	c.t.Cleanup(func() { c.terminate(&apiv1.WorkflowExecution{WorkflowId: run.GetWorkflowId()}) })
	return run
}

// decoded are search attributes as Cadence has them, each value decoded from
// its JSON.
func decoded(t *testing.T, attributes *apiv1.SearchAttributes) map[string]any {
	t.Helper()
	out := map[string]any{}
	for name, value := range attributes.GetIndexedFields() {
		var v any
		if err := json.Unmarshal(value.GetData(), &v); err != nil {
			t.Fatalf("the search attribute %s is %q: %v", name, value.GetData(), err)
		}
		out[name] = v
	}
	return out
}

// searchAttributes are the search attributes that a description of the
// frontend of Cadence gives a run.
func (c *cadenceTest) searchAttributes(run *apiv1.WorkflowExecution) map[string]any {
	c.t.Helper()
	resp, err := call(10*time.Second, func(ctx context.Context) (*apiv1.DescribeWorkflowExecutionResponse, error) {
		return c.workflow.DescribeWorkflowExecution(ctx, &apiv1.DescribeWorkflowExecutionRequest{Domain: testDomain, WorkflowExecution: run})
	})
	if err != nil {
		c.t.Fatalf("describe %s: %v", run.GetWorkflowId(), err)
	}
	return decoded(c.t, resp.GetWorkflowExecutionInfo().GetSearchAttributes())
}

// isUpsert reports whether an event records an upsert of search attributes.
func isUpsert(ev *apiv1.HistoryEvent) bool {
	return ev.GetUpsertWorkflowSearchAttributesEventAttributes() != nil
}

// awaitUpserts waits until the history of a run has n upserts of search
// attributes.
func (c *cadenceTest) awaitUpserts(run *apiv1.WorkflowExecution, n int) {
	c.t.Helper()
	c.eventually(fmt.Sprintf("%d upserts of search attributes", n), 2*time.Minute, func() error {
		events := c.history(run)
		if got := countEvents(events, isUpsert); got != n {
			return fmt.Errorf("%d upserts in %d events, the last %s", got, len(events), eventName(events[len(events)-1]))
		}
		return nil
	})
}

// taggedDescription is what describeWorkflow answers, with the search
// attributes of the run.
type taggedDescription struct {
	workflowDescription
	SearchAttributes map[string]any `json:"searchAttributes"`
}

// A function of each runtime starts a workflow with search attributes on the
// real Cadence, and a description of the run shows them. Cadence refuses a
// start that names an attribute the cluster does not have, or gives one a
// value of another type, and the function gets its words with
// CS_VALIDATION_FAILED.
func TestCadenceFunctionsStartWorkflowsWithSearchAttributes(t *testing.T) {
	installed := install(t, reachingCadence, owningTestDomain)
	cadence := newCadenceTest(t)

	t.Run("cs-js", func(t *testing.T) {
		in, c := wfSubtest(t, installed, cadence)
		function, workflowID, signaled, tasklist := unique("wfattrs"), unique("tagged-order"), unique("tagged-cart"), unique("tl-tagged")
		t.Cleanup(func() {
			c.terminate(&apiv1.WorkflowExecution{WorkflowId: workflowID})
			c.terminate(&apiv1.WorkflowExecution{WorkflowId: signaled})
		})
		if status, body := in.publishWorkflowClient(function, "cs-js", "function.js", map[string][]byte{"function.js": []byte(jsWorkflowClient)}, []string{testDomain}, 30_000); status != http.StatusCreated {
			t.Fatalf("the publish answered %d %s", status, body)
		}
		start := func(id string, attributes map[string]any) map[string]any {
			return map[string]any{
				"domain": testDomain, "workflowId": id, "workflowType": "TaggedFlow", "taskList": tasklist,
				"executionStartToCloseTimeoutSeconds": 300, "searchAttributes": attributes,
			}
		}
		attributes := map[string]any{
			"CustomKeywordField": "paid", "CustomStringField": "a red bicycle", "CustomIntField": float64(7), "CustomDoubleField": 1.5,
			"CustomBoolField": true, "CustomDatetimeField": "2026-12-29T10:00:00Z",
		}
		var run workflowRun
		in.callWorkflowAPI(function, map[string]any{"call": "startWorkflow", "args": start(workflowID, attributes)}).answered(t, "the start", &run)
		execution := &apiv1.WorkflowExecution{WorkflowId: workflowID, RunId: run.RunID}
		// Cadence has each value as the JSON of what the function gave.
		started := c.history(execution)[0].GetWorkflowExecutionStartedEventAttributes().GetSearchAttributes().GetIndexedFields()
		if string(started["CustomKeywordField"].GetData()) != `"paid"` || string(started["CustomIntField"].GetData()) != `7` || string(started["CustomBoolField"].GetData()) != `true` {
			t.Fatalf("Cadence started the run with the search attributes %v", started)
		}
		var described taggedDescription
		in.callWorkflowAPI(function, map[string]any{"call": "describeWorkflow", "args": map[string]any{"domain": testDomain, "workflowId": workflowID}}).
			answered(t, "the description", &described)
		if described.RunID != run.RunID || !reflect.DeepEqual(described.SearchAttributes, attributes) {
			t.Fatalf("the description has the search attributes %v, want %v", described.SearchAttributes, attributes)
		}

		// A signal with a start starts its run with them too.
		in.callWorkflowAPI(function, map[string]any{"call": "signalWithStartWorkflow", "args": func() map[string]any {
			args := start(signaled, map[string]any{"CustomKeywordField": "signaled"})
			args["signalName"] = "hello"
			return args
		}()}).answered(t, "the signal with a start", &run)
		if got, want := c.searchAttributes(&apiv1.WorkflowExecution{WorkflowId: signaled, RunId: run.RunID}), map[string]any{"CustomKeywordField": "signaled"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the run of the signal with a start has the search attributes %v, want %v", got, want)
		}

		// A name the cluster does not have, and a value of another type than
		// the attribute's, are refused by Cadence, and no run starts.
		for name, refused := range map[string]struct {
			attributes map[string]any
			says       string
		}{
			"an unknown name":         {map[string]any{"NoSuchField": "x"}, "NoSuchField is not a valid search attribute key"},
			"a value of another type": {map[string]any{"CustomIntField": "seven"}, `"seven" is not a valid search attribute value for key CustomIntField`},
		} {
			id := unique("tagged-refused")
			in.callWorkflowAPI(function, map[string]any{"call": "startWorkflow", "args": start(id, refused.attributes)}).
				failed(t, "a start with "+name, "CS_VALIDATION_FAILED", refused.says, false)
			in.callWorkflowAPI(function, map[string]any{"call": "describeWorkflow", "args": map[string]any{"domain": testDomain, "workflowId": id}}).
				failed(t, "the description of a run that did not start", "CS_NOT_FOUND", "", false)
		}
	})

	t.Run("cs-python", func(t *testing.T) {
		in, c := wfSubtest(t, installed, cadence)
		if _, err := exec.LookPath("python3"); err != nil {
			t.Skipf("cs-server runs cs-python functions with the python3 on its PATH: %v", err)
		}
		function, workflowID, tasklist := unique("wfattrs-py"), unique("py-tagged"), unique("tl-py-tagged")
		t.Cleanup(func() { c.terminate(&apiv1.WorkflowExecution{WorkflowId: workflowID}) })
		if status, body := in.publishWorkflowClient(function, "cs-python", "function.py", map[string][]byte{"function.py": []byte(pyWorkflowClient)}, []string{testDomain}, 30_000); status != http.StatusCreated {
			t.Fatalf("the publish answered %d %s", status, body)
		}
		var run workflowRun
		in.callWorkflowAPI(function, map[string]any{
			"call": "start_workflow", "args": []any{testDomain, workflowID, "TaggedPyFlow", tasklist},
			"kwargs": map[string]any{"execution_start_to_close_timeout_seconds": 300, "search_attributes": map[string]any{"CustomKeywordField": "from-python", "CustomIntField": 3}},
		}).answered(t, "the start", &run)
		var described taggedDescription
		in.callWorkflowAPI(function, map[string]any{"call": "describe_workflow", "args": []any{testDomain, workflowID}, "kwargs": map[string]any{"run_id": run.RunID}}).
			answered(t, "the description", &described)
		if want := map[string]any{"CustomKeywordField": "from-python", "CustomIntField": float64(3)}; described.RunID != run.RunID || !reflect.DeepEqual(described.SearchAttributes, want) {
			t.Fatalf("the description has the search attributes %v, want %v", described.SearchAttributes, want)
		}
		in.callWorkflowAPI(function, map[string]any{
			"call": "start_workflow", "args": []any{testDomain, unique("py-refused"), "TaggedPyFlow", tasklist},
			"kwargs": map[string]any{"execution_start_to_close_timeout_seconds": 300, "search_attributes": map[string]any{"NoSuchField": 1}},
		}).failed(t, "a start with an unknown name", "CS_VALIDATION_FAILED", "NoSuchField is not a valid search attribute key", false)
	})

	t.Run("cs-wasm", func(t *testing.T) {
		in, c := wfSubtest(t, installed, cadence)
		function, workflowID, tasklist := unique("wfattrs-wasm"), unique("wasm-tagged"), unique("tl-wasm-tagged")
		t.Cleanup(func() { c.terminate(&apiv1.WorkflowExecution{WorkflowId: workflowID}) })
		g := newWFGuest()
		start := fmt.Sprintf(`{"domain":%q,"workflowId":%q,"workflowType":"TaggedWasmFlow","taskList":%q,"executionStartToCloseTimeoutSeconds":300,`+
			`"searchAttributes":{"CustomKeywordField":"from-wasm","CustomIntField":2}}`, testDomain, workflowID, tasklist)
		g.call("cs_cadence_start_workflow", 3, g.text(start), wasmmod.I32Const(wfBuf)).expect(0, `{"failed":"start"}`)
		g.call("cs_cadence_describe_workflow", 3, g.text(fmt.Sprintf(`{"domain":%q,"workflowId":%q}`, testDomain, workflowID)), wasmmod.I32Const(wfBuf)).
			expect(0, `{"failed":"describe"}`)
		if status, body := in.publishWorkflowClient(function, "cs-wasm", "module.wasm", map[string][]byte{"module.wasm": g.answerBuffer()}, []string{testDomain}, 30_000); status != http.StatusCreated {
			t.Fatalf("the publish answered %d %s", status, body)
		}
		status, _, body := in.web(function, "prod", map[string]any{}, nil)
		var described taggedDescription
		if err := json.Unmarshal([]byte(body), &described); status != http.StatusOK || err != nil {
			t.Fatalf("the module answered %d %s: %v", status, body, err)
		}
		if want := map[string]any{"CustomKeywordField": "from-wasm", "CustomIntField": float64(2)}; described.WorkflowID != workflowID || !reflect.DeepEqual(described.SearchAttributes, want) {
			t.Fatalf("the module described %s, want the search attributes %v", body, want)
		}
	})
}

// The workflow of the test reads the search attributes of its run, sets
// some, and sets one more in a later decision task, whose replay makes the
// first upsert again.
const taggingFlow = `export default async function(input, ctx) {
  const started = cs.workflow.searchAttributes();
  cs.workflow.upsertSearchAttributes({ CustomIntField: 8, CustomBoolField: true });
  const upserted = cs.workflow.searchAttributes();
  await cs.workflow.waitForSignal("again");
  cs.workflow.upsertSearchAttributes({ CustomStringField: "second pass" });
  const again = cs.workflow.searchAttributes();
  await cs.workflow.waitForSignal("done");
  return { started, upserted, again };
}`

// A Sous workflow sets search attributes of its run: Cadence records each
// upsert once, whatever the replays, a description of the run shows those of
// its start with the upserts merged in, and the workflow reads the same.
func TestCadenceAWorkflowUpsertsSearchAttributes(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, tasklist := unique("cad-tagging"), unique("tagging")
	in.publishCadence(flow, taggingFlow, "workflow", 5_000)
	in.deleteLater(in.functionPath(flow))
	in.bind(unique("w-tagging"), tasklist, "workflow", map[string]string{"TaggingFlow": flow})

	run := c.startTagged("TaggingFlow", tasklist, nil, map[string]string{"CustomKeywordField": `"k1"`, "CustomIntField": `7`})
	atStart := map[string]any{"CustomKeywordField": "k1", "CustomIntField": float64(7)}
	upserted := map[string]any{"CustomKeywordField": "k1", "CustomIntField": float64(8), "CustomBoolField": true}
	again := map[string]any{"CustomKeywordField": "k1", "CustomIntField": float64(8), "CustomBoolField": true, "CustomStringField": "second pass"}

	c.awaitUpserts(run, 1)
	if got := c.searchAttributes(run); !reflect.DeepEqual(got, upserted) {
		t.Fatalf("after the first upsert Cadence describes the run with %v, want %v", got, upserted)
	}
	c.signal(run, "again", nil)
	c.awaitUpserts(run, 2)
	if got := c.searchAttributes(run); !reflect.DeepEqual(got, again) {
		t.Fatalf("after the second upsert Cadence describes the run with %v, want %v", got, again)
	}
	c.signal(run, "done", nil)
	events := c.awaitClosed(run)
	want := map[string]any{"started": atStart, "upserted": upserted, "again": again}
	if got := resultOfRun(t, events); !reflect.DeepEqual(got, want) {
		t.Fatalf("the workflow read %v\nwant %v", got, want)
	}
	if upserts, failed := countEvents(events, isUpsert), countEvents(events, func(ev *apiv1.HistoryEvent) bool { return ev.GetDecisionTaskFailedEventAttributes() != nil }); upserts != 2 || failed != 0 {
		t.Fatalf("the history has %d upserts and %d failed decisions, want 2 and none", upserts, failed)
	}
	var first map[string]any
	for _, ev := range events {
		if isUpsert(ev) {
			first = decoded(t, ev.GetUpsertWorkflowSearchAttributesEventAttributes().GetSearchAttributes())
			break
		}
	}
	if want := map[string]any{"CustomIntField": float64(8), "CustomBoolField": true}; !reflect.DeepEqual(first, want) {
		t.Fatalf("the first upsert set %v, want %v", first, want)
	}
}

// The workflow of the test sets a search attribute the cluster does not
// have.
const mistaggingFlow = `export default async function() {
  cs.workflow.upsertSearchAttributes({ NoSuchField: "x" });
  await cs.workflow.waitForSignal("never");
}`

// Cadence fails the decision task of a workflow that sets a search attribute
// the cluster does not have, saying which, and the run stays open.
func TestCadenceFailsTheDecisionThatUpsertsAnUnknownSearchAttribute(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, tasklist := unique("cad-mistagging"), unique("mistagging")
	in.publishCadence(flow, mistaggingFlow, "workflow", 5_000)
	in.deleteLater(in.functionPath(flow))
	in.bind(unique("w-mistagging"), tasklist, "workflow", map[string]string{"MistaggingFlow": flow})

	run := c.startCleanly("MistaggingFlow", tasklist, nil)
	events := c.awaitHistory(run, "a failed decision", func(ev *apiv1.HistoryEvent) bool { return ev.GetDecisionTaskFailedEventAttributes() != nil })
	c.terminate(run)
	for _, ev := range events {
		if failed := ev.GetDecisionTaskFailedEventAttributes(); failed != nil {
			if why := string(failed.GetFailure().GetDetails()); failed.GetCause() != apiv1.DecisionTaskFailedCause_DECISION_TASK_FAILED_CAUSE_BAD_SEARCH_ATTRIBUTES ||
				!strings.Contains(why, "NoSuchField is not a valid search attribute key") {
				t.Fatalf("the decision failed with %v: %s", failed.GetCause(), why)
			}
			break
		}
	}
	if upserts := countEvents(events, isUpsert); upserts != 0 {
		t.Fatalf("Cadence recorded %d upserts of an attribute it does not have", upserts)
	}
}

// The parent of the test starts a child with search attributes and one
// without, and answers what each child read of its own.
const taggedParentFlow = `export default async function(input, ctx) {
  const tagged = cs.workflow.executeChild("TaggedChildFlow", null, {
    taskList: input.children, searchAttributes: { CustomKeywordField: "child", CustomIntField: 3 },
  });
  const plain = cs.workflow.executeChild("TaggedChildFlow", null, { taskList: input.children });
  const started = await tagged.started;
  return { child: started, tagged: await tagged, plain: await plain, own: cs.workflow.searchAttributes() };
}`

const taggedChildFlow = `export default async function() {
  return cs.workflow.searchAttributes();
}`

// A Sous workflow starts a child with search attributes: the child's run has
// them, and reads them, while a child started without any has none, not
// those of its parent.
func TestCadenceStartsAChildWithSearchAttributes(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	parent, child, parents, children := unique("cad-tagged-parent"), unique("cad-tagged-child"), unique("tagged-parents"), unique("tagged-children")
	for name, source := range map[string]string{parent: taggedParentFlow, child: taggedChildFlow} {
		in.publishCadence(name, source, "workflow", 5_000)
		in.deleteLater(in.functionPath(name))
	}
	in.bind(unique("w-tagged-parents"), parents, "workflow", map[string]string{"TaggedParentFlow": parent})
	in.bind(unique("w-tagged-children"), children, "workflow", map[string]string{"TaggedChildFlow": child})

	run := c.startTagged("TaggedParentFlow", parents, map[string]any{"children": children}, map[string]string{"CustomKeywordField": `"parent"`})
	got := resultOfRun(t, c.awaitClosed(run))
	started, _ := got["child"].(map[string]any)
	ofChild := map[string]any{"CustomKeywordField": "child", "CustomIntField": float64(3)}
	want := map[string]any{"child": started, "tagged": ofChild, "plain": map[string]any{}, "own": map[string]any{"CustomKeywordField": "parent"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the parent completed with %v\nwant %v", got, want)
	}
	childRun := &apiv1.WorkflowExecution{WorkflowId: run.GetRunId() + "-child-0", RunId: fmt.Sprint(started["runId"])}
	if got := c.searchAttributes(childRun); !reflect.DeepEqual(got, ofChild) {
		t.Fatalf("Cadence describes the child with %v, want %v", got, ofChild)
	}
	if got := decoded(t, c.history(childRun)[0].GetWorkflowExecutionStartedEventAttributes().GetSearchAttributes()); !reflect.DeepEqual(got, ofChild) {
		t.Fatalf("the child started with %v, want %v", got, ofChild)
	}
	if got := c.searchAttributes(&apiv1.WorkflowExecution{WorkflowId: run.GetRunId() + "-child-1"}); len(got) != 0 {
		t.Fatalf("Cadence describes the child started without search attributes with %v", got)
	}
}

// The workflow of the test runs four times: the first run sets a search
// attribute and continues as new, the second continues with attributes of
// its choice, the third with none, and the last completes with what each run
// read of its own.
const carryingFlow = `export default async function(input, ctx) {
  const round = (input.seen || []).length + 1;
  if (round === 1) cs.workflow.upsertSearchAttributes({ CustomIntField: 2 });
  const seen = (input.seen || []).concat([cs.workflow.searchAttributes()]);
  if (round === 1) cs.workflow.continueAsNew({ seen });
  if (round === 2) cs.workflow.continueAsNew({ seen }, { searchAttributes: { CustomKeywordField: "third" } });
  if (round === 3) cs.workflow.continueAsNew({ seen }, { searchAttributes: {} });
  return { seen };
}`

// A Sous workflow that continues as new keeps the search attributes of its
// run, those of its start with its upserts, in the run that follows, unless
// it names others for it, or none.
func TestCadenceARunContinuedAsNewKeepsItsSearchAttributes(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, tasklist := unique("cad-carrying"), unique("carrying")
	in.publishCadence(flow, carryingFlow, "workflow", 5_000)
	in.deleteLater(in.functionPath(flow))
	in.bind(unique("w-carrying"), tasklist, "workflow", map[string]string{"CarryingFlow": flow})

	kept := map[string]any{"CustomKeywordField": "first", "CustomIntField": float64(2)}
	rounds := []map[string]any{kept, kept, {"CustomKeywordField": "third"}, {}}
	run := c.startTagged("CarryingFlow", tasklist, map[string]any{}, map[string]string{"CustomKeywordField": `"first"`})
	var last []*apiv1.HistoryEvent
	for round, want := range rounds {
		events := c.awaitRunEnd(run)
		if got := c.searchAttributes(run); !reflect.DeepEqual(got, want) {
			t.Fatalf("Cadence describes run %d with %v, want %v", round+1, got, want)
		}
		continued := events[len(events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes()
		if continued == nil {
			last = events
			if round != len(rounds)-1 {
				t.Fatalf("run %d ended with %s, want it to continue as new", round+1, eventName(events[len(events)-1]))
			}
			break
		}
		run = &apiv1.WorkflowExecution{WorkflowId: run.GetWorkflowId(), RunId: continued.GetNewExecutionRunId()}
	}
	if last == nil {
		t.Fatalf("the workflow did not complete in %d runs", len(rounds))
	}
	want := map[string]any{"seen": []any{rounds[0], rounds[1], rounds[2], rounds[3]}}
	if got := resultOfRun(t, last); !reflect.DeepEqual(got, want) {
		t.Fatalf("the last run completed with %v\nwant %v", got, want)
	}
}
