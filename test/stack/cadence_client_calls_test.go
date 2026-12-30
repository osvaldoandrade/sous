//go:build stack && cadence

package stack

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// adminTestDomain is the Cadence domain the configuration of the stack gives
// a tenant of its own (admin-dev): the domain the tenant of the tests does
// not own.
const adminTestDomain = "sous-admin-test"

// reachingCadence gives the processes of the installation the Cadence of
// make cadence-up, without the cadence role: the invoker serves the calls of
// functions to Cadence, and no poller takes the tasks of the bindings of the
// stack.
func reachingCadence(in *installation, config string) string {
	in.env = append(in.env, "CS_CADENCE_ADDR="+stackEnv(in.t, "SOUS_CADENCE_ADDR"))
	return config
}

// givingDomains returns the setup that gives the tenants of the installation
// the Cadence domains domains, in place of those the configuration of the
// stack gives them: a configuration may name cs_cadence_poller.tenant_domains
// once.
func givingDomains(domains map[string][]string) setup {
	return func(in *installation, config string) string {
		var block strings.Builder
		block.WriteString("  tenant_domains:\n")
		tenants := make([]string, 0, len(domains))
		for tenant := range domains {
			tenants = append(tenants, tenant)
		}
		sort.Strings(tenants)
		for _, tenant := range tenants {
			listed, _ := json.Marshal(domains[tenant])
			fmt.Fprintf(&block, "    %s: %s\n", tenant, listed)
		}
		lines := strings.SplitAfter(config, "\n")
		for i, line := range lines {
			if line != "  tenant_domains:\n" {
				continue
			}
			end := i + 1
			for end < len(lines) && (strings.HasPrefix(lines[end], "    ") || strings.TrimSpace(lines[end]) == "") {
				end++
			}
			return strings.Join(lines[:i], "") + block.String() + strings.Join(lines[end:], "")
		}
		const poller = "cs_cadence_poller:\n"
		if !strings.Contains(config, poller) {
			in.t.Fatal("the configuration has no cs_cadence_poller")
		}
		return strings.Replace(config, poller, poller+block.String(), 1)
	}
}

// ownDomains are the domains the tests give the tenants of the stack: the
// tenant of the tests owns the test domain, and the admin tenant a domain of
// its own.
func ownDomains(in *installation) map[string][]string {
	return map[string][]string{in.tenant: {testDomain}, "admin-dev": {adminTestDomain}}
}

// owningTestDomain gives the tenant of the installation the test domain, and
// the admin tenant its own.
func owningTestDomain(in *installation, config string) string {
	return givingDomains(ownDomains(in))(in, config)
}

// publishWorkflowClient creates a function of runtime, whose entry is entry,
// and publishes files with a manifest whose capabilities.cadence lists
// domains, under the alias prod, for timeoutMS at the most. It answers the
// status and the body of the publish.
func (in *installation) publishWorkflowClient(name, runtime, entry string, files map[string][]byte, domains []string, timeoutMS int) (int, []byte) {
	in.t.Helper()
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name, "runtime": runtime, "entry": entry}, nil)
	listed, _ := json.Marshal(domains)
	manifest := fmt.Sprintf(`{"schema":"cs.function.script.v1","runtime":%q,"entry":%q,"handler":"default",
 "limits":{"timeoutMs":%d,"memoryMb":64,"maxConcurrency":4},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000},
 "cadence":{"domains":%s}}}`, runtime, entry, timeoutMS, listed)
	encoded := map[string]string{"manifest.json": base64.StdEncoding.EncodeToString([]byte(manifest))}
	for file, content := range files {
		encoded[file] = base64.StdEncoding.EncodeToString(content)
	}
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{"files": encoded}, &draft)
	status, _, answer := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": "prod",
		"config": map[string]any{"timeout_ms": timeoutMS, "max_concurrency": 4, "authz": map[string]any{
			"invoke_http_roles": []string{"cs:function:invoke:http", "cs:function:invoke:api"},
		}},
	}, nil)
	return status, answer
}

// workflowAnswer is what a function of these tests answers for a call of the
// workflow API it made: what the call answered, or the error it failed with.
type workflowAnswer struct {
	Answer json.RawMessage  `json:"answer"`
	Error  *workflowFailure `json:"error"`
}

// workflowFailure is the error a call of the workflow API failed with, as a
// function of these tests answers it.
type workflowFailure struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// noWorkflowAnswer is the code askWorkflowAPI gives a call whose function
// gave no answer of these tests: no code of the platform has it.
const noWorkflowAnswer = "TEST_NO_ANSWER"

// askWorkflowAPI asks function, by HTTP, to make the call of the workflow
// API request names, and answers what the function answered. A function
// that could not be reached, or answered otherwise, gives an answer that
// failed with noWorkflowAnswer, saying why. It fails no test, so that a
// goroutine of a test may call it.
func (in *installation) askWorkflowAPI(function string, request map[string]any) workflowAnswer {
	noAnswer := func(format string, args ...any) workflowAnswer {
		return workflowAnswer{Error: &workflowFailure{Code: noWorkflowAnswer, Message: fmt.Sprintf(format, args...)}}
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return noAnswer("%v: %v", request, err)
	}
	req, err := http.NewRequest(http.MethodPost, in.gateway+"/v1/web/"+in.tenant+"/default/"+function+"/prod", bytes.NewReader(raw))
	if err != nil {
		return noAnswer("%s: %v", function, err)
	}
	req.Header.Set("Authorization", "Bearer "+in.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return noAnswer("%s: %v", function, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return noAnswer("%s: %v", function, err)
	}
	if resp.StatusCode != http.StatusOK {
		return noAnswer("%s answered %d %s to %v", function, resp.StatusCode, body, request)
	}
	var answer workflowAnswer
	if err := json.Unmarshal(body, &answer); err != nil {
		return noAnswer("%s answered %s: %v", function, body, err)
	}
	return answer
}

// callWorkflowAPI is askWorkflowAPI for the goroutine of the test, which it
// fails when the function gave no answer.
func (in *installation) callWorkflowAPI(function string, request map[string]any) workflowAnswer {
	in.t.Helper()
	answer := in.askWorkflowAPI(function, request)
	if answer.Error != nil && answer.Error.Code == noWorkflowAnswer {
		in.t.Fatal(answer.Error.Message)
	}
	return answer
}

// answered fails the test unless the call succeeded, and decodes what it
// answered into into, when into is not nil.
func (a workflowAnswer) answered(t *testing.T, what string, into any) {
	t.Helper()
	if a.Error != nil {
		t.Fatalf("%s failed: %+v", what, *a.Error)
	}
	if into != nil {
		if err := json.Unmarshal(a.Answer, into); err != nil {
			t.Fatalf("%s answered %s: %v", what, a.Answer, err)
		}
	}
}

// failed fails the test unless the call failed with code, saying says, with
// the word on retrying the contract gives the code.
func (a workflowAnswer) failed(t *testing.T, what, code, says string, retryable bool) {
	t.Helper()
	if a.Error == nil || a.Error.Code != code || !strings.Contains(a.Error.Message, says) || a.Error.Retryable != retryable {
		t.Fatalf("%s answered %s %+v; want %s saying %q, retryable %v", what, a.Answer, a.Error, code, says, retryable)
	}
}

// jsWorkflowClient is a cs-js function that makes the call of the workflow
// API its request names, cs.cadence[call](args), and answers what the call
// answered, or the error it threw.
const jsWorkflowClient = `export default function (event) {
  const req = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.body)))
  try {
    const answer = cs.cadence[req.call](req.args)
    return { answer: answer === undefined ? null : answer }
  } catch (e) {
    return { error: { code: e.code, message: e.message, retryable: e.retryable } }
  }
}
`

// pyWorkflowClient is the cs-python function that does what jsWorkflowClient
// does, with the arguments and the keyword arguments of its request.
const pyWorkflowClient = `import base64
import json

import cs


def handler(event, ctx):
    req = json.loads(base64.b64decode(event["body"]))
    try:
        answer = getattr(cs.cadence, req["call"])(*req.get("args", []), **req.get("kwargs", {}))
    except cs.HostError as e:
        return {"error": {"code": e.code, "message": e.message, "retryable": e.retryable}}
    return {"answer": answer}
`

// workflowDescription is what describeWorkflow answers.
type workflowDescription struct {
	WorkflowID   string          `json:"workflowId"`
	RunID        string          `json:"runId"`
	WorkflowType string          `json:"workflowType"`
	TaskList     string          `json:"taskList"`
	Status       string          `json:"status"`
	CloseStatus  *string         `json:"closeStatus"`
	StartTimeMS  int64           `json:"startTimeMs"`
	CloseTimeMS  *int64          `json:"closeTimeMs"`
	Memo         json.RawMessage `json:"memo"`
}

// workflowRun is what startWorkflow and signalWithStartWorkflow answer.
type workflowRun struct {
	WorkflowID string `json:"workflowId"`
	RunID      string `json:"runId"`
}

// answerQueryTask takes the next query task of tasklist, a query a function
// made that Cadence dispatches to the workers of the workflow as a decision
// task with a query (a legacy query), and answers it with what answer makes
// of the query, through RespondQueryTaskCompleted. A decision task that comes
// first, such as one Cadence scheduled again after its time ran out, is
// answered with no decision, which leaves the run waiting.
func (c *cadenceTest) answerQueryTask(tasklist string, answer func(*apiv1.WorkflowQuery) *apiv1.WorkflowQueryResult) {
	c.t.Helper()
	c.eventually("a query task on "+tasklist, 3*time.Minute, func() error {
		task, err := call(70*time.Second, func(ctx context.Context) (*apiv1.PollForDecisionTaskResponse, error) {
			return c.worker.PollForDecisionTask(ctx, &apiv1.PollForDecisionTaskRequest{Domain: testDomain, TaskList: &apiv1.TaskList{Name: tasklist}, Identity: "sous-test"})
		})
		if err != nil {
			return err
		}
		if len(task.GetTaskToken()) == 0 {
			return fmt.Errorf("the long poll ended empty")
		}
		if task.GetQuery() == nil {
			if _, err := call(10*time.Second, func(ctx context.Context) (*apiv1.RespondDecisionTaskCompletedResponse, error) {
				return c.worker.RespondDecisionTaskCompleted(ctx, &apiv1.RespondDecisionTaskCompletedRequest{TaskToken: task.GetTaskToken(), Identity: "sous-test"})
			}); err != nil {
				return err
			}
			return fmt.Errorf("a decision task came before the query")
		}
		_, err = call(10*time.Second, func(ctx context.Context) (*apiv1.RespondQueryTaskCompletedResponse, error) {
			return c.worker.RespondQueryTaskCompleted(ctx, &apiv1.RespondQueryTaskCompletedRequest{TaskToken: task.GetTaskToken(), Result: answer(task.GetQuery())})
		})
		return err
	})
}

// decisionToComplete completes a run with result as JSON.
func decisionToComplete(result string) *apiv1.Decision {
	return &apiv1.Decision{Attributes: &apiv1.Decision_CompleteWorkflowExecutionDecisionAttributes{
		CompleteWorkflowExecutionDecisionAttributes: &apiv1.CompleteWorkflowExecutionDecisionAttributes{Result: &apiv1.Payload{Data: []byte(result)}},
	}}
}

// decisionToCancel cancels a run whose cancellation was asked, with details
// as JSON.
func decisionToCancel(details string) *apiv1.Decision {
	return &apiv1.Decision{Attributes: &apiv1.Decision_CancelWorkflowExecutionDecisionAttributes{
		CancelWorkflowExecutionDecisionAttributes: &apiv1.CancelWorkflowExecutionDecisionAttributes{Details: &apiv1.Payload{Data: []byte(details)}},
	}}
}

// decideNothing answers a decision task with no decision: the run waits.
func decideNothing([]*apiv1.HistoryEvent) []*apiv1.Decision { return nil }

// A cs-js function started by HTTP talks to workflows of its tenant's domain
// on the real Cadence: it starts runs, signals one, queries it, describes
// it, waits for its result, cancels and terminates runs, and sends a signal
// with a start. The test answers the decision and the query tasks of the
// runs itself. A function may not name a domain of another tenant: its
// publish is refused, and a call to a domain its manifest does not list is
// refused before Cadence is asked. In a function process of its own, where
// the calls cross the pipe to the invoker, and inside the invoker.
func TestCadenceFunctionsStartAndTalkToWorkflows(t *testing.T) {
	for mode, setups := range map[string][]setup{
		"a process per function": {reachingCadence, owningTestDomain},
		"in the invoker":         {reachingCadence, owningTestDomain, inPlace},
	} {
		t.Run(mode, func(t *testing.T) { talkToWorkflows(t, install(t, setups...)) })
	}
}

func talkToWorkflows(t *testing.T, in *installation) {
	c := newCadenceTest(t)
	function := unique("wfclient")
	if status, body := in.publishWorkflowClient(function, "cs-js", "function.js", map[string][]byte{"function.js": []byte(jsWorkflowClient)}, []string{testDomain}, 60_000); status != http.StatusCreated {
		t.Fatalf("the publish answered %d %s", status, body)
	}
	// A domain of another tenant is refused at publish, naming the domain.
	refused := unique("wfclient-other")
	status, body := in.publishWorkflowClient(refused, "cs-js", "function.js", map[string][]byte{"function.js": []byte(jsWorkflowClient)}, []string{testDomain, adminTestDomain}, 60_000)
	if status != http.StatusForbidden || !strings.Contains(string(body), "CS_AUTHZ_DENIED") || !strings.Contains(string(body), adminTestDomain) {
		t.Fatalf("a publish naming the domain of another tenant answered %d %s", status, body)
	}

	ordered, carted, ended := unique("order"), unique("cart"), unique("ended")
	tasklists := map[string]string{ordered: unique("tl-order"), carted: unique("tl-cart"), ended: unique("tl-ended")}
	t.Cleanup(func() {
		for workflowID := range tasklists {
			c.terminate(&apiv1.WorkflowExecution{WorkflowId: workflowID})
		}
	})
	start := func(workflowID string, more map[string]any) map[string]any {
		args := map[string]any{
			"domain": testDomain, "workflowId": workflowID, "workflowType": "LotCFlow", "taskList": tasklists[workflowID],
			"executionStartToCloseTimeoutSeconds": 300, "taskStartToCloseTimeoutSeconds": 30,
		}
		for k, v := range more {
			args[k] = v
		}
		return args
	}

	// A start, with an input and a memo, that Cadence records as the
	// function sent it.
	var run workflowRun
	in.callWorkflowAPI(function, map[string]any{"call": "startWorkflow", "args": start(ordered, map[string]any{
		"input": map[string]any{"sku": "a-1", "qty": 2}, "memo": map[string]any{"owner": "lot-c"},
	})}).answered(t, "the start", &run)
	if run.WorkflowID != ordered || run.RunID == "" {
		t.Fatalf("the start answered %+v", run)
	}
	execution := &apiv1.WorkflowExecution{WorkflowId: ordered, RunId: run.RunID}
	started := c.history(execution)[0].GetWorkflowExecutionStartedEventAttributes()
	if started.GetWorkflowType().GetName() != "LotCFlow" || started.GetTaskList().GetName() != tasklists[ordered] || string(started.GetInput().GetData()) != `{"qty":2,"sku":"a-1"}` {
		t.Fatalf("Cadence started %v", started)
	}
	// A second start of the ID the run holds is refused, naming the run.
	in.callWorkflowAPI(function, map[string]any{"call": "startWorkflow", "args": start(ordered, nil)}).
		failed(t, "a second start", "CS_ALREADY_EXISTS", run.RunID, false)
	// So is a start that says nothing of how long the run may take.
	in.callWorkflowAPI(function, map[string]any{"call": "startWorkflow", "args": map[string]any{
		"domain": testDomain, "workflowId": unique("bare"), "workflowType": "LotCFlow", "taskList": tasklists[ordered],
	}}).failed(t, "a start without a timeout", "CS_VALIDATION_FAILED", "executionStartToCloseTimeoutSeconds is required", false)
	// A domain the manifest does not list is refused before Cadence is
	// asked.
	in.callWorkflowAPI(function, map[string]any{"call": "describeWorkflow", "args": map[string]any{"domain": adminTestDomain, "workflowId": ordered}}).
		failed(t, "a description in another domain", "CS_RUNTIME_CAPABILITY_DENIED", "is not one of capabilities.cadence.domains", false)

	// The first decision leaves the run waiting; a signal reaches it.
	c.decide(tasklists[ordered], decideNothing)
	in.callWorkflowAPI(function, map[string]any{"call": "signalWorkflow", "args": map[string]any{
		"domain": testDomain, "workflowId": ordered, "runId": run.RunID, "signalName": "poke", "input": map[string]any{"k": "v"},
	}}).answered(t, "the signal", nil)
	c.awaitHistory(execution, "the signal of the function", func(ev *apiv1.HistoryEvent) bool {
		signaled := ev.GetWorkflowExecutionSignaledEventAttributes()
		return signaled.GetSignalName() == "poke" && string(signaled.GetInput().GetData()) == `{"k":"v"}`
	})
	c.decide(tasklists[ordered], decideNothing)

	// A query the workflow answers, and one it fails.
	queried := make(chan workflowAnswer, 1)
	go func() {
		queried <- in.askWorkflowAPI(function, map[string]any{"call": "queryWorkflow", "args": map[string]any{
			"domain": testDomain, "workflowId": ordered, "queryType": "state", "args": []string{"full"},
		}})
	}()
	c.answerQueryTask(tasklists[ordered], func(q *apiv1.WorkflowQuery) *apiv1.WorkflowQueryResult {
		if q.GetQueryType() != "state" || string(q.GetQueryArgs().GetData()) != `["full"]` {
			t.Errorf("the query reached the workflow as %v", q)
		}
		return &apiv1.WorkflowQueryResult{ResultType: apiv1.QueryResultType_QUERY_RESULT_TYPE_ANSWERED, Answer: &apiv1.Payload{Data: []byte(`{"state":"waiting","signals":1}`)}}
	})
	var state struct {
		State   string `json:"state"`
		Signals int    `json:"signals"`
	}
	(<-queried).answered(t, "the query", &state)
	if state.State != "waiting" || state.Signals != 1 {
		t.Fatalf("the query answered %+v", state)
	}
	go func() {
		queried <- in.askWorkflowAPI(function, map[string]any{"call": "queryWorkflow", "args": map[string]any{"domain": testDomain, "workflowId": ordered, "queryType": "nope"}})
	}()
	c.answerQueryTask(tasklists[ordered], func(*apiv1.WorkflowQuery) *apiv1.WorkflowQueryResult {
		return &apiv1.WorkflowQueryResult{ResultType: apiv1.QueryResultType_QUERY_RESULT_TYPE_FAILED, ErrorMessage: "no handler for nope"}
	})
	(<-queried).failed(t, "a query the workflow failed", "CS_CADENCE_QUERY_FAILED", "no handler for nope", false)

	// A description of the open run, with the memo of its start.
	var described workflowDescription
	in.callWorkflowAPI(function, map[string]any{"call": "describeWorkflow", "args": map[string]any{"domain": testDomain, "workflowId": ordered}}).
		answered(t, "the description", &described)
	if described.RunID != run.RunID || described.WorkflowType != "LotCFlow" || described.TaskList != tasklists[ordered] || described.Status != "OPEN" ||
		described.CloseStatus != nil || described.CloseTimeMS != nil || described.StartTimeMS <= 0 || string(described.Memo) != `{"owner":"lot-c"}` {
		t.Fatalf("the description of the open run is %+v, memo %s", described, described.Memo)
	}
	// The result of a run still open when the wait ends.
	in.callWorkflowAPI(function, map[string]any{"call": "workflowResult", "args": map[string]any{"domain": testDomain, "workflowId": ordered, "timeoutMs": 1500}}).
		failed(t, "the result of an open run", "CS_RUNTIME_TIMEOUT", "is still open", true)
	// The result of a run that completes while the function waits.
	results := make(chan workflowAnswer, 1)
	go func() {
		results <- in.askWorkflowAPI(function, map[string]any{"call": "workflowResult", "args": map[string]any{
			"domain": testDomain, "workflowId": ordered, "runId": run.RunID, "timeoutMs": 40_000,
		}})
	}()
	time.Sleep(2 * time.Second)
	c.signal(execution, "finish", nil)
	c.decide(tasklists[ordered], func([]*apiv1.HistoryEvent) []*apiv1.Decision {
		return []*apiv1.Decision{decisionToComplete(`{"total":3}`)}
	})
	var total struct {
		Total int `json:"total"`
	}
	(<-results).answered(t, "the result", &total)
	if total.Total != 3 {
		t.Fatalf("the result is %+v", total)
	}
	in.callWorkflowAPI(function, map[string]any{"call": "describeWorkflow", "args": map[string]any{"domain": testDomain, "workflowId": ordered}}).
		answered(t, "the description of the closed run", &described)
	if described.Status != "CLOSED" || described.CloseStatus == nil || *described.CloseStatus != "COMPLETED" || described.CloseTimeMS == nil {
		t.Fatalf("the description of the completed run is %+v", described)
	}

	// A cancellation, asked twice, that the workflow takes: its result is the
	// failure of a canceled run, and a run that closed is not found.
	var canceled workflowRun
	in.callWorkflowAPI(function, map[string]any{"call": "startWorkflow", "args": start(carted, nil)}).answered(t, "the start to cancel", &canceled)
	for range 2 {
		in.callWorkflowAPI(function, map[string]any{"call": "cancelWorkflow", "args": map[string]any{"domain": testDomain, "workflowId": carted, "cause": "lot-c asks"}}).
			answered(t, "the cancellation", nil)
	}
	c.decide(tasklists[carted], func(events []*apiv1.HistoryEvent) []*apiv1.Decision {
		for _, ev := range events {
			if asked := ev.GetWorkflowExecutionCancelRequestedEventAttributes(); asked != nil && asked.GetCause() == "lot-c asks" {
				return []*apiv1.Decision{decisionToCancel(`"bye"`)}
			}
		}
		t.Errorf("the decision task has no cancellation the function asked for: %d events", len(events))
		return nil
	})
	c.awaitHistory(&apiv1.WorkflowExecution{WorkflowId: carted, RunId: canceled.RunID}, "canceled", func(ev *apiv1.HistoryEvent) bool {
		return ev.GetWorkflowExecutionCanceledEventAttributes() != nil
	})
	in.callWorkflowAPI(function, map[string]any{"call": "workflowResult", "args": map[string]any{"domain": testDomain, "workflowId": carted}}).
		failed(t, "the result of a canceled run", "CS_CADENCE_WORKFLOW_FAILED", `was canceled: "bye"`, false)
	in.callWorkflowAPI(function, map[string]any{"call": "cancelWorkflow", "args": map[string]any{"domain": testDomain, "workflowId": carted, "runId": canceled.RunID}}).
		failed(t, "the cancellation of a closed run", "CS_NOT_FOUND", "", false)

	// A signal with a start starts the run its signal goes to, and the next
	// goes to the same run; a termination ends it.
	var withStart, again workflowRun
	signalWithStart := map[string]any{"call": "signalWithStartWorkflow", "args": start(ended, map[string]any{"signalName": "hello", "signalInput": "hi"})}
	in.callWorkflowAPI(function, signalWithStart).answered(t, "the signal with a start", &withStart)
	in.callWorkflowAPI(function, signalWithStart).answered(t, "the second signal with a start", &again)
	if withStart.RunID == "" || again != withStart {
		t.Fatalf("the signals with a start went to %+v and %+v", withStart, again)
	}
	endedRun := &apiv1.WorkflowExecution{WorkflowId: ended, RunId: withStart.RunID}
	hellos := 0
	for _, ev := range c.history(endedRun) {
		if signaled := ev.GetWorkflowExecutionSignaledEventAttributes(); signaled.GetSignalName() == "hello" && string(signaled.GetInput().GetData()) == `"hi"` {
			hellos++
		}
	}
	if hellos != 2 {
		t.Fatalf("the run has %d of the two signals", hellos)
	}
	in.callWorkflowAPI(function, map[string]any{"call": "terminateWorkflow", "args": map[string]any{
		"domain": testDomain, "workflowId": ended, "reason": "lot-c done", "details": map[string]any{"why": "test"},
	}}).answered(t, "the termination", nil)
	events := c.awaitClosed(endedRun)
	terminated := events[len(events)-1].GetWorkflowExecutionTerminatedEventAttributes()
	if terminated.GetReason() != "lot-c done" || string(terminated.GetDetails().GetData()) != `{"why":"test"}` {
		t.Fatalf("the run closed with %v", events[len(events)-1])
	}
	in.callWorkflowAPI(function, map[string]any{"call": "workflowResult", "args": map[string]any{"domain": testDomain, "workflowId": ended}}).
		failed(t, "the result of a terminated run", "CS_CADENCE_WORKFLOW_FAILED", `was terminated: lot-c done: {"why":"test"}`, false)
	in.callWorkflowAPI(function, map[string]any{"call": "describeWorkflow", "args": map[string]any{"domain": testDomain, "workflowId": ended}}).
		answered(t, "the description of the terminated run", &described)
	if described.CloseStatus == nil || *described.CloseStatus != "TERMINATED" {
		t.Fatalf("the description of the terminated run is %+v", described)
	}
	in.callWorkflowAPI(function, map[string]any{"call": "terminateWorkflow", "args": map[string]any{"domain": testDomain, "workflowId": ended, "runId": withStart.RunID}}).
		failed(t, "the termination of a closed run", "CS_NOT_FOUND", "", false)
}

// A domain the configuration takes from the tenant after a version named it
// is refused by the invoker at every call, whatever the manifest says.
func TestCadenceRefusesADomainTakenFromTheTenant(t *testing.T) {
	const taken = "sous-lotc-taken"
	in := install(t, reachingCadence, func(in *installation, config string) string {
		domains := ownDomains(in)
		domains[in.tenant] = append(domains[in.tenant], taken)
		return givingDomains(domains)(in, config)
	})
	function := unique("wfclient-taken")
	if status, body := in.publishWorkflowClient(function, "cs-js", "function.js", map[string][]byte{"function.js": []byte(jsWorkflowClient)}, []string{testDomain, taken}, 30_000); status != http.StatusCreated {
		t.Fatalf("the publish answered %d %s", status, body)
	}
	in.kill()
	raw, err := os.ReadFile(in.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(in.config, []byte(givingDomains(ownDomains(in))(in, string(raw))), 0o600); err != nil {
		t.Fatal(err)
	}
	in.start()
	in.callWorkflowAPI(function, map[string]any{"call": "describeWorkflow", "args": map[string]any{"domain": taken, "workflowId": "any"}}).
		failed(t, "a call to a domain taken from the tenant", "CS_RUNTIME_CAPABILITY_DENIED", "is not one of the domains of tenant "+in.tenant, false)
}

// wfGuest assembles a cs-wasm module that makes calls of the workflow API,
// as a module in .wat would.
type wfGuest struct {
	imports []wasmmod.Import
	data    []byte
	body    []byte
}

// wfBuf is where the module keeps the cs_buf of what a call answers; its
// text lies below.
const wfBuf int32 = 1024

func newWFGuest() *wfGuest { return &wfGuest{data: make([]byte, 16)} }

// text places s in the memory of the module, and is the instructions that
// push where it is and its length.
func (g *wfGuest) text(s string) []byte {
	ptr := int32(len(g.data))
	g.data = append(g.data, s...)
	if int32(len(g.data)) > wfBuf {
		panic("the text of the module runs into its buffer")
	}
	return append(wasmmod.I32Const(ptr), wasmmod.I32Const(int32(len(s)))...)
}

// call calls the import name, which takes params i32 and returns a status,
// with args.
func (g *wfGuest) call(name string, params int, args ...[]byte) *wfGuest {
	i := slices.IndexFunc(g.imports, func(imp wasmmod.Import) bool { return imp.Name == name })
	if i < 0 {
		types := make([]wasmmod.ValueType, params)
		for p := range types {
			types[p] = wasmmod.I32
		}
		g.imports = append(g.imports, wasmmod.Import{Name: name, Params: types, Results: []wasmmod.ValueType{wasmmod.I32}})
		i = len(g.imports) - 1
	}
	for _, arg := range args {
		g.body = append(g.body, arg...)
	}
	g.body = append(g.body, wasmmod.Call(i)...)
	return g
}

// expect goes on when the last call returned status, and otherwise answers
// otherwise.
func (g *wfGuest) expect(status int32, otherwise string) {
	g.body = append(g.body, wasmmod.I32Const(status)...)
	g.body = append(g.body, 0x47, 0x04, 0x40) // i32.ne; if
	ptr := int32(len(g.data))
	g.text(otherwise)
	g.body = append(g.body, wasmmod.Answer(uint32(ptr), uint32(len(otherwise)))...)
	g.body = append(g.body, 0x0f, 0x0b) // return; end
}

// answerBuffer ends handle with the bytes of the cs_buf, and builds the
// module.
func (g *wfGuest) answerBuffer() []byte {
	g.body = append(g.body, wasmmod.I32Const(wfBuf)...)
	g.body = append(g.body, 0x35, 0x02, 0x00) // i64.load32_u: the address
	g.body = append(g.body, wasmmod.I64Const(32)...)
	g.body = append(g.body, 0x86) // i64.shl
	g.body = append(g.body, wasmmod.I32Const(wfBuf)...)
	g.body = append(g.body, 0x35, 0x02, 0x04) // i64.load32_u offset=4: the length
	g.body = append(g.body, 0x84)             // i64.or
	return wasmmod.Module{MinPages: 1, Imports: g.imports, Data: g.data, Handle: g.body}.Build()
}

// wfSubtest is in and c for the subtest t: what fails in the subtest fails
// it, and not the test that runs it.
func wfSubtest(t *testing.T, in *installation, c *cadenceTest) (*installation, *cadenceTest) {
	inSubtest, cSubtest := *in, *c
	inSubtest.t, cSubtest.t = t, t
	return &inSubtest, &cSubtest
}

// A cs-python function and a cs-wasm one start a workflow of the domain of
// their tenant and describe it, on the real Cadence, and are refused a
// domain their manifest does not list, as a cs-js function is.
func TestCadencePythonAndWasmFunctionsStartWorkflows(t *testing.T) {
	installed := install(t, reachingCadence, owningTestDomain)
	cadence := newCadenceTest(t)

	t.Run("cs-python", func(t *testing.T) {
		in, c := wfSubtest(t, installed, cadence)
		if _, err := exec.LookPath("python3"); err != nil {
			t.Skipf("cs-server runs cs-python functions with the python3 on its PATH: %v", err)
		}
		function, workflowID, tasklist := unique("wfclient-py"), unique("py-order"), unique("tl-py")
		t.Cleanup(func() { c.terminate(&apiv1.WorkflowExecution{WorkflowId: workflowID}) })
		if status, body := in.publishWorkflowClient(function, "cs-python", "function.py", map[string][]byte{"function.py": []byte(pyWorkflowClient)}, []string{testDomain}, 30_000); status != http.StatusCreated {
			t.Fatalf("the publish answered %d %s", status, body)
		}
		var run workflowRun
		in.callWorkflowAPI(function, map[string]any{
			"call": "start_workflow", "args": []any{testDomain, workflowID, "LotCPyFlow", tasklist, map[string]any{"n": 1}},
			"kwargs": map[string]any{"execution_start_to_close_timeout_seconds": 300, "memo": map[string]any{"from": "python"}},
		}).answered(t, "the start", &run)
		if run.WorkflowID != workflowID || run.RunID == "" {
			t.Fatalf("the start answered %+v", run)
		}
		started := c.history(&apiv1.WorkflowExecution{WorkflowId: workflowID, RunId: run.RunID})[0].GetWorkflowExecutionStartedEventAttributes()
		if string(started.GetInput().GetData()) != `{"n":1}` || started.GetWorkflowType().GetName() != "LotCPyFlow" {
			t.Fatalf("Cadence started %v", started)
		}
		var described workflowDescription
		in.callWorkflowAPI(function, map[string]any{"call": "describe_workflow", "args": []any{testDomain, workflowID}, "kwargs": map[string]any{"run_id": run.RunID}}).
			answered(t, "the description", &described)
		if described.RunID != run.RunID || described.Status != "OPEN" || described.CloseStatus != nil || string(described.Memo) != `{"from":"python"}` {
			t.Fatalf("the description is %+v, memo %s", described, described.Memo)
		}
		in.callWorkflowAPI(function, map[string]any{"call": "describe_workflow", "args": []any{adminTestDomain, workflowID}}).
			failed(t, "a description in another domain", "CS_RUNTIME_CAPABILITY_DENIED", "is not one of capabilities.cadence.domains", false)
	})

	t.Run("cs-wasm", func(t *testing.T) {
		in, c := wfSubtest(t, installed, cadence)
		function, refusing, workflowID, tasklist := unique("wfclient-wasm"), unique("wfclient-wasm-refused"), unique("wasm-order"), unique("tl-wasm")
		t.Cleanup(func() { c.terminate(&apiv1.WorkflowExecution{WorkflowId: workflowID}) })
		g := newWFGuest()
		start := fmt.Sprintf(`{"domain":%q,"workflowId":%q,"workflowType":"LotCWasmFlow","taskList":%q,"input":{"n":2},"executionStartToCloseTimeoutSeconds":300}`, testDomain, workflowID, tasklist)
		g.call("cs_cadence_start_workflow", 3, g.text(start), wasmmod.I32Const(wfBuf)).expect(0, `{"failed":"start"}`)
		g.call("cs_cadence_describe_workflow", 3, g.text(fmt.Sprintf(`{"domain":%q,"workflowId":%q}`, testDomain, workflowID)), wasmmod.I32Const(wfBuf)).
			expect(0, `{"failed":"describe"}`)
		if status, body := in.publishWorkflowClient(function, "cs-wasm", "module.wasm", map[string][]byte{"module.wasm": g.answerBuffer()}, []string{testDomain}, 30_000); status != http.StatusCreated {
			t.Fatalf("the publish answered %d %s", status, body)
		}
		status, _, body := in.web(function, "prod", map[string]any{}, nil)
		var described workflowDescription
		if err := json.Unmarshal([]byte(body), &described); status != http.StatusOK || err != nil {
			t.Fatalf("the module answered %d %s: %v", status, body, err)
		}
		if described.WorkflowID != workflowID || described.RunID == "" || described.WorkflowType != "LotCWasmFlow" || described.Status != "OPEN" {
			t.Fatalf("the module described %s", body)
		}
		started := c.history(&apiv1.WorkflowExecution{WorkflowId: workflowID, RunId: described.RunID})[0].GetWorkflowExecutionStartedEventAttributes()
		if string(started.GetInput().GetData()) != `{"n":2}` {
			t.Fatalf("Cadence started %v", started)
		}

		refused := newWFGuest()
		refused.call("cs_cadence_describe_workflow", 3, refused.text(fmt.Sprintf(`{"domain":%q,"workflowId":%q}`, adminTestDomain, workflowID)), wasmmod.I32Const(wfBuf)).
			expect(-2, `{"failed":"the refusal"}`)
		refused.call("cs_last_error", 1, wasmmod.I32Const(wfBuf)).expect(0, `{"failed":"the last error"}`)
		if status, body := in.publishWorkflowClient(refusing, "cs-wasm", "module.wasm", map[string][]byte{"module.wasm": refused.answerBuffer()}, []string{testDomain}, 30_000); status != http.StatusCreated {
			t.Fatalf("the publish answered %d %s", status, body)
		}
		status, _, body = in.web(refusing, "prod", map[string]any{}, nil)
		var last struct {
			Code      string `json:"code"`
			Message   string `json:"message"`
			Retryable bool   `json:"retryable"`
		}
		if err := json.Unmarshal([]byte(body), &last); status != http.StatusOK || err != nil {
			t.Fatalf("the module answered %d %s: %v", status, body, err)
		}
		if last.Code != "CS_RUNTIME_CAPABILITY_DENIED" || !strings.Contains(last.Message, "is not one of capabilities.cadence.domains") || last.Retryable {
			t.Fatalf("the module was refused with %+v", last)
		}
	})
}

// fnTestCLI builds cs alone, as install builds the programs of an
// installation, for a test that runs cs fn test and needs no server.
func fnTestCLI(t *testing.T) *cli {
	t.Helper()
	dir := t.TempDir()
	build := exec.Command("go", "build", "-o", dir+string(filepath.Separator), "../../cmd/cs-cli")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build cs: %v\n%s", err, out)
	}
	return &cli{t: t, bin: filepath.Join(dir, "cs-cli"), home: t.TempDir()}
}

// fnTestWorkflowClient is a cs-js function for cs fn test: it starts the run
// its event describes, describes it, and asks for a description of it in
// the domain event.other, and answers what each call answered.
const fnTestWorkflowClient = `export default function (event) {
  const run = cs.cadence.startWorkflow(event.start)
  const described = cs.cadence.describeWorkflow({ domain: event.start.domain, workflowId: run.workflowId, runId: run.runId })
  let refused = null
  try {
    cs.cadence.describeWorkflow({ domain: event.other, workflowId: run.workflowId })
  } catch (e) {
    refused = { code: e.code, message: e.message }
  }
  return { statusCode: 200, body: JSON.stringify({ run, described, refused }) }
}
`

// cs fn test --stack runs a function on this machine whose calls reach the
// real Cadence the configuration of the stack names, on the domains it gives
// the tenant: the run the function starts is in Cadence after the command,
// with the search attributes of its start, and a domain of another tenant is
// refused, though the manifest lists it.
func TestCadenceFnTestOnTheStackStartsWorkflows(t *testing.T) {
	c := newCadenceTest(t)
	tenant := stackEnv(t, "SOUS_STACK_TENANT")
	raw, err := os.ReadFile(stackEnv(t, "SOUS_STACK_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	in := &installation{t: t, tenant: tenant}
	config := filepath.Join(t.TempDir(), "sous.yaml")
	if err := os.WriteFile(config, []byte(givingDomains(ownDomains(in))(in, string(raw))), 0o600); err != nil {
		t.Fatal(err)
	}
	local := fnTestCLI(t)
	local.env = append(local.env, "CS_CADENCE_ADDR="+stackEnv(t, "SOUS_CADENCE_ADDR"))
	local.file("wf/manifest.json", fmt.Sprintf(`{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":20000,"memoryMb":64,"maxConcurrency":1},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000},
 "cadence":{"domains":[%q,%q]}}}`, testDomain, adminTestDomain))
	local.file("wf/function.js", fnTestWorkflowClient)

	workflowID, tasklist := unique("fntest-order"), unique("tl-fntest")
	t.Cleanup(func() { c.terminate(&apiv1.WorkflowExecution{WorkflowId: workflowID}) })
	event, _ := json.Marshal(map[string]any{
		"start": map[string]any{
			"domain": testDomain, "workflowId": workflowID, "workflowType": "LotCLocalFlow", "taskList": tasklist,
			"input": map[string]any{"from": "cs fn test"}, "executionStartToCloseTimeoutSeconds": 300,
			"searchAttributes": map[string]any{"CustomKeywordField": "cs fn test"},
		},
		"other": adminTestDomain,
	})
	r := local.run("fn", "test", filepath.Join(local.home, "wf"), "--stack", config, "--tenant", tenant, "--data", string(event), "-o", "json")
	var res api.InvokeResult
	if err := json.Unmarshal([]byte(r.stdout), &res); err != nil || r.code != 0 || res.Status != "success" || res.Result == nil {
		t.Fatalf("cs fn test --stack exited %d and printed %q: %v\n%s", r.code, r.stdout, err, strings.TrimSpace(r.stderr))
	}
	var saw struct {
		Run       workflowRun       `json:"run"`
		Described taggedDescription `json:"described"`
		Refused   *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"refused"`
	}
	if err := json.Unmarshal([]byte(res.Result.Body), &saw); err != nil {
		t.Fatalf("the function answered %q: %v", res.Result.Body, err)
	}
	if saw.Run.WorkflowID != workflowID || saw.Run.RunID == "" {
		t.Fatalf("the start answered %+v", saw.Run)
	}
	if saw.Described.RunID != saw.Run.RunID || saw.Described.WorkflowType != "LotCLocalFlow" || saw.Described.TaskList != tasklist || saw.Described.Status != "OPEN" {
		t.Fatalf("the description is %+v", saw.Described)
	}
	if want := map[string]any{"CustomKeywordField": "cs fn test"}; !reflect.DeepEqual(saw.Described.SearchAttributes, want) {
		t.Fatalf("the description has the search attributes %v, want %v", saw.Described.SearchAttributes, want)
	}
	if saw.Refused == nil || saw.Refused.Code != "CS_RUNTIME_CAPABILITY_DENIED" || !strings.Contains(saw.Refused.Message, "is not one of the domains of tenant "+tenant) {
		t.Fatalf("a description in the domain of another tenant answered %+v", saw.Refused)
	}
	started := c.history(&apiv1.WorkflowExecution{WorkflowId: workflowID, RunId: saw.Run.RunID})[0].GetWorkflowExecutionStartedEventAttributes()
	if started.GetWorkflowType().GetName() != "LotCLocalFlow" || started.GetTaskList().GetName() != tasklist || string(started.GetInput().GetData()) != `{"from":"cs fn test"}` {
		t.Fatalf("Cadence started %v", started)
	}
}
