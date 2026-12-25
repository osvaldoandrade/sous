package workflow

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// runStarted is the WorkflowExecutionStarted event of the runs of these
// tests: the task list and the timeouts that a child and a continuation of
// the run take when the workflow names none.
func runStarted(input string) cadence.HistoryEvent {
	return cadence.HistoryEvent{
		Type: cadence.EventWorkflowExecutionStarted, Payload: []byte(input),
		Tasklist: "flows", ExecutionStartToCloseTimeout: time.Hour, TaskStartToCloseTimeout: 10 * time.Second,
	}
}

// inDomain runs src with exec over a history of the run run-1 of the domain
// orders.
func inDomain(t *testing.T, exec *Executor, src string, events ...cadence.HistoryEvent) (Result, error) {
	t.Helper()
	task := &cadence.DecisionTask{Domain: "orders", WorkflowType: "Flow", WorkflowID: "wf-1", RunID: "run-1", History: history(events...)}
	return exec.Execute(context.Background(), []byte(src), task)
}

// decided is what src decides over the history, in the domain orders, or
// fails the test.
func decided(t *testing.T, src string, events ...cadence.HistoryEvent) []cadence.Decision {
	t.Helper()
	got, err := inDomain(t, &Executor{}, src, events...)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	return got.Decisions
}

// signalExternal signals another run, and its promise resolves once Cadence
// delivered the signal, or rejects with an Error that names the run and
// gives Cadence's cause.
func TestSignalExternalSignalsAnotherRun(t *testing.T) {
	src := `export default async function() {
		await cs.workflow.signalExternal("other-wf", "other-run", "ping", { n: 1 });
		try {
			await cs.workflow.signalExternal("gone-wf", null, "ping");
		} catch (e) {
			return { message: e.message, workflowId: e.workflowId, runId: e.runId, signalName: e.signalName, kind: e.kind, reason: e.reason };
		}
	}`
	events := []cadence.HistoryEvent{runStarted(`{}`), decisionStarted()}
	first := decided(t, src, events...)
	want := &cadence.SignalExternalWorkflowDecision{
		Domain: "orders", WorkflowID: "other-wf", RunID: "other-run", SignalName: "ping", Input: []byte(`{"n":1}`), Control: "signal-0",
	}
	if len(first) != 1 || !reflect.DeepEqual(first[0].SignalExternalWorkflowExecution, want) {
		t.Fatalf("decisions = %+v", first)
	}
	events = append(events,
		cadence.HistoryEvent{Type: cadence.EventSignalExternalWorkflowExecutionInitiated, Control: "signal-0", SignalName: "ping", Domain: "orders", WorkflowID: "other-wf", RunID: "other-run"},
		cadence.HistoryEvent{Type: cadence.EventExternalWorkflowExecutionSignaled, InitiatedEventID: 3, Control: "signal-0"},
		decisionStarted())
	second := decided(t, src, events...)
	want = &cadence.SignalExternalWorkflowDecision{Domain: "orders", WorkflowID: "gone-wf", SignalName: "ping", Control: "signal-1"}
	if len(second) != 1 || !reflect.DeepEqual(second[0].SignalExternalWorkflowExecution, want) {
		t.Fatalf("once the first signal went: %+v", second)
	}
	events = append(events,
		cadence.HistoryEvent{Type: cadence.EventSignalExternalWorkflowExecutionInitiated, Control: "signal-1", SignalName: "ping", Domain: "orders", WorkflowID: "gone-wf"},
		cadence.HistoryEvent{Type: cadence.EventSignalExternalWorkflowExecutionFailed, InitiatedEventID: 6, Control: "signal-1", Reason: "UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION"},
		decisionStarted())
	got := completion(t, decided(t, src, events...))
	wantErr := map[string]any{
		"message": "signal ping to workflow gone-wf failed: UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION", "workflowId": "gone-wf", "runId": "",
		"signalName": "ping", "kind": "failed", "reason": "UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION",
	}
	if !reflect.DeepEqual(got, wantErr) {
		t.Fatalf("the failed signal = %v\nwant %v", got, wantErr)
	}
}

// cancelExternal asks Cadence to cancel another run, and its promise
// resolves once Cadence recorded the request, or rejects with an Error that
// names the run and gives Cadence's cause.
func TestCancelExternalAsksToCancelAnotherRun(t *testing.T) {
	src := `export default async function() {
		await cs.workflow.cancelExternal("other-wf");
		try {
			await cs.workflow.cancelExternal("done-wf", "done-run");
		} catch (e) {
			return { message: e.message, workflowId: e.workflowId, runId: e.runId, kind: e.kind, reason: e.reason };
		}
	}`
	events := []cadence.HistoryEvent{runStarted(`{}`), decisionStarted()}
	first := decided(t, src, events...)
	want := &cadence.RequestCancelExternalWorkflowDecision{Domain: "orders", WorkflowID: "other-wf", Control: "cancel-0"}
	if len(first) != 1 || !reflect.DeepEqual(first[0].RequestCancelExternalWorkflowExecution, want) {
		t.Fatalf("decisions = %+v", first)
	}
	events = append(events,
		cadence.HistoryEvent{Type: cadence.EventRequestCancelExternalWorkflowExecutionInitiated, Control: "cancel-0", Domain: "orders", WorkflowID: "other-wf"},
		cadence.HistoryEvent{Type: cadence.EventExternalWorkflowExecutionCancelRequested, InitiatedEventID: 3},
		decisionStarted())
	second := decided(t, src, events...)
	want = &cadence.RequestCancelExternalWorkflowDecision{Domain: "orders", WorkflowID: "done-wf", RunID: "done-run", Control: "cancel-1"}
	if len(second) != 1 || !reflect.DeepEqual(second[0].RequestCancelExternalWorkflowExecution, want) {
		t.Fatalf("once the first request went: %+v", second)
	}
	events = append(events,
		cadence.HistoryEvent{Type: cadence.EventRequestCancelExternalWorkflowExecutionInitiated, Control: "cancel-1", Domain: "orders", WorkflowID: "done-wf", RunID: "done-run"},
		cadence.HistoryEvent{Type: cadence.EventRequestCancelExternalWorkflowExecutionFailed, InitiatedEventID: 6, Control: "cancel-1", Reason: "WORKFLOW_ALREADY_COMPLETED"},
		decisionStarted())
	got := completion(t, decided(t, src, events...))
	wantErr := map[string]any{
		"message": "cancel request to workflow done-wf failed: WORKFLOW_ALREADY_COMPLETED", "workflowId": "done-wf", "runId": "done-run",
		"kind": "failed", "reason": "WORKFLOW_ALREADY_COMPLETED",
	}
	if !reflect.DeepEqual(got, wantErr) {
		t.Fatalf("the failed request = %v\nwant %v", got, wantErr)
	}
}

// A history that has another signal name, or another workflow ID, at the
// name of a signal or a cancel request contradicts the code.
func TestASignalOrACancelElsewhereIsNondeterministic(t *testing.T) {
	_, err := inDomain(t, &Executor{}, `export default function() { return cs.workflow.signalExternal("wf", "", "ping") }`, runStarted(`{}`), decisionStarted(),
		cadence.HistoryEvent{Type: cadence.EventSignalExternalWorkflowExecutionInitiated, Control: "signal-0", SignalName: "pong", WorkflowID: "wf"}, decisionStarted())
	if err == nil || !strings.Contains(err.Error(), `nondeterministic signal at signal-0: history had "pong", code sends "ping"`) {
		t.Fatalf("another signal = %v", err)
	}
	_, err = inDomain(t, &Executor{}, `export default function() { return cs.workflow.cancelExternal("wf") }`, runStarted(`{}`), decisionStarted(),
		cadence.HistoryEvent{Type: cadence.EventRequestCancelExternalWorkflowExecutionInitiated, Control: "cancel-0", WorkflowID: "other"}, decisionStarted())
	if err == nil || !strings.Contains(err.Error(), `nondeterministic cancel request at cancel-0: history had "other", code requests "wf"`) {
		t.Fatalf("another cancel request = %v", err)
	}
}

// The calls to other runs refuse what they cannot send with a TypeError,
// which the workflow may catch.
func TestACallToAnotherRunWithoutWhatItNeedsIsATypeError(t *testing.T) {
	for call, want := range map[string]string{
		`cs.workflow.executeChild()`:                                              "executeChild: the workflow type is required",
		`cs.workflow.executeChild("Child", () => 1)`:                              "executeChild: the input is not JSON",
		`cs.workflow.executeChild("Child", null, { taskList: 5 })`:                "executeChild: the options are not valid",
		`cs.workflow.executeChild("Child", null, { parentClosePolicy: "x" })`:     `executeChild: the parentClosePolicy "x" is not terminate, requestCancel or abandon`,
		`cs.workflow.executeChild("Child", null, { workflowIdReusePolicy: "x" })`: `executeChild: the workflowIdReusePolicy "x" is not allowDuplicateFailedOnly, allowDuplicate, rejectDuplicate or terminateIfRunning`,
		`cs.workflow.executeChild("Child").signal()`:                              "signal: the signal name is required",
		`cs.workflow.signalExternal(null, "", "ping")`:                            "signalExternal: the workflow ID is required",
		`cs.workflow.signalExternal("wf", "", "")`:                                "signalExternal: the signal name is required",
		`cs.workflow.signalExternal("wf", "", "ping", () => 1)`:                   "signalExternal: the input is not JSON",
		`cs.workflow.cancelExternal()`:                                            "cancelExternal: the workflow ID is required",
		`cs.workflow.cancelExternal("wf", "", { domain: 1 })`:                     "cancelExternal: the options are not valid",
		`cs.workflow.continueAsNew(() => 1)`:                                      "continueAsNew: the input is not JSON",
		`cs.workflow.continueAsNew({}, { taskList: [] })`:                         "continueAsNew: the options are not valid",
	} {
		_, err := inDomain(t, &Executor{}, `export default async function() { return await `+call+` }`, runStarted(`{}`), decisionStarted())
		if err == nil || !strings.Contains(err.Error(), "TypeError: "+want) {
			t.Errorf("%s = %v, want a TypeError %q", call, err, want)
		}
		caught := decided(t, `export default function() { try { `+call+` } catch (e) { return e instanceof TypeError } }`, runStarted(`{}`), decisionStarted())
		if got := completion(t, caught); got != true {
			t.Errorf("%s: the workflow caught %v, want a TypeError", call, got)
		}
	}
}

// A workflow names the domain of its run, or leaves the domain out, as it
// likes; it names another domain only when the executor allows that one.
func TestAWorkflowNamesAnotherDomainOnlyWhenAllowed(t *testing.T) {
	billingOnly := &Executor{OtherDomain: func(domain string) bool { return domain == "billing" }}
	calls := map[string]func(d cadence.Decision) string{
		`cs.workflow.executeChild("Child", null, OPTIONS)`: func(d cadence.Decision) string { return d.StartChildWorkflowExecution.Domain },
		`cs.workflow.signalExternal("wf", "", "ping", null, OPTIONS)`: func(d cadence.Decision) string {
			return d.SignalExternalWorkflowExecution.Domain
		},
		`cs.workflow.cancelExternal("wf", "", OPTIONS)`: func(d cadence.Decision) string { return d.RequestCancelExternalWorkflowExecution.Domain },
	}
	for _, tc := range []struct {
		options string
		exec    *Executor
		want    string // the domain of the decision, or the TypeError
	}{
		{`undefined`, &Executor{}, "orders"},
		{`{}`, &Executor{}, "orders"},
		{`{ domain: "orders" }`, &Executor{}, "orders"},
		{`{ domain: "billing" }`, &Executor{}, `the domain "billing" is not one this workflow may use`},
		{`{ domain: "billing" }`, billingOnly, "billing"},
		{`{ domain: "shipping" }`, billingOnly, `the domain "shipping" is not one this workflow may use`},
	} {
		for call, domainOf := range calls {
			src := `export default function() { return ` + strings.Replace(call, "OPTIONS", tc.options, 1) + ` }`
			got, err := inDomain(t, tc.exec, src, runStarted(`{}`), decisionStarted())
			switch {
			case strings.HasPrefix(tc.want, "the domain"):
				if err == nil || !strings.Contains(err.Error(), "TypeError: ") || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("%s with %s: %v, want a TypeError %q", call, tc.options, err, tc.want)
				}
			case err != nil:
				t.Errorf("%s with %s: %v", call, tc.options, err)
			case len(got.Decisions) != 1 || domainOf(got.Decisions[0]) != tc.want:
				t.Errorf("%s with %s decided %+v, want the domain %s", call, tc.options, got.Decisions, tc.want)
			}
		}
	}
}

// fakeCadence plays the part of Cadence for the decisions of a run: it
// records each decision as its Initiated event, ends it as the workflow
// asked (a child starts and completes, a signal and a cancel request are
// delivered), and starts the next decision task.
func fakeCadence(events []cadence.HistoryEvent, decisions []cadence.Decision) []cadence.HistoryEvent {
	add := func(ev cadence.HistoryEvent) int64 {
		ev.ID = int64(len(events) + 1)
		events = append(events, ev)
		return ev.ID
	}
	for _, d := range decisions {
		switch d.Type {
		case cadence.DecisionStartChildWorkflowExecution:
			c := d.StartChildWorkflowExecution
			id := add(cadence.HistoryEvent{Type: cadence.EventStartChildWorkflowExecutionInitiated, Control: c.Control, WorkflowID: c.WorkflowID, WorkflowType: c.WorkflowType})
			add(cadence.HistoryEvent{Type: cadence.EventChildWorkflowExecutionStarted, InitiatedEventID: id, WorkflowID: c.WorkflowID, RunID: "run-of-" + c.WorkflowID})
			result, _ := json.Marshal("done " + c.WorkflowType)
			add(cadence.HistoryEvent{Type: cadence.EventChildWorkflowExecutionCompleted, InitiatedEventID: id, Payload: result})
		case cadence.DecisionSignalExternalWorkflowExecution:
			s := d.SignalExternalWorkflowExecution
			id := add(cadence.HistoryEvent{Type: cadence.EventSignalExternalWorkflowExecutionInitiated, Control: s.Control, SignalName: s.SignalName, WorkflowID: s.WorkflowID})
			add(cadence.HistoryEvent{Type: cadence.EventExternalWorkflowExecutionSignaled, InitiatedEventID: id, Control: s.Control})
		case cadence.DecisionRequestCancelExternalWorkflowExecution:
			c := d.RequestCancelExternalWorkflowExecution
			id := add(cadence.HistoryEvent{Type: cadence.EventRequestCancelExternalWorkflowExecutionInitiated, Control: c.Control, WorkflowID: c.WorkflowID})
			add(cadence.HistoryEvent{Type: cadence.EventExternalWorkflowExecutionCancelRequested, InitiatedEventID: id})
		default:
		}
	}
	add(decisionStarted())
	return events
}

// control is the name a decision about another run carries.
func control(d cadence.Decision) string {
	switch d.Type {
	case cadence.DecisionStartChildWorkflowExecution:
		return d.StartChildWorkflowExecution.Control
	case cadence.DecisionSignalExternalWorkflowExecution:
		return d.SignalExternalWorkflowExecution.Control
	case cadence.DecisionRequestCancelExternalWorkflowExecution:
		return d.RequestCancelExternalWorkflowExecution.Control
	default:
		return string(d.Type)
	}
}

// A run that reaches other runs, decided task after task over the history
// each task leaves, decides each call once, and every replay of a history
// decides the same.
func TestEachCallToAnotherRunIsDecidedOnce(t *testing.T) {
	src := `export default async function() {
		const [a, b] = [cs.workflow.executeChild("A", null), cs.workflow.executeChild("B", null)];
		await Promise.all([a.signal("go"), cs.workflow.signalExternal("peer", "", "hello")]);
		const results = await Promise.all([a, b]);
		await b.cancel();
		await cs.workflow.cancelExternal("peer");
		const c = await cs.workflow.executeChild("C", results);
		return results.concat([c]);
	}`
	events := []cadence.HistoryEvent{runStarted(`{}`), decisionStarted()}
	seen := map[string]int{}
	for task := 0; ; task++ {
		if task > 10 {
			t.Fatalf("the run did not close: %+v", seen)
		}
		decisions := decided(t, src, events...)
		if again := decided(t, src, events...); !reflect.DeepEqual(again, decisions) {
			t.Fatalf("task %d: two replays decided\n%+v\nand\n%+v", task, decisions, again)
		}
		for _, d := range decisions {
			seen[control(d)]++
		}
		if last := decisions[len(decisions)-1]; last.Type == cadence.DecisionCompleteWorkflowExecution {
			if got := completion(t, decisions); !reflect.DeepEqual(got, []any{"done A", "done B", "done C"}) {
				t.Fatalf("completed with %v", got)
			}
			break
		}
		events = fakeCadence(events, decisions)
	}
	want := map[string]int{
		"child-0": 1, "child-1": 1, "child-2": 1, "signal-0": 1, "signal-1": 1, "cancel-0": 1, "cancel-1": 1,
		string(cadence.DecisionCompleteWorkflowExecution): 1,
	}
	if !reflect.DeepEqual(seen, want) {
		t.Fatalf("decided %v, want each call once: %v", seen, want)
	}
}
