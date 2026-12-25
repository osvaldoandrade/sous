package workflow

import (
	"cmp"
	"fmt"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// The calls of this file and of child.go reach other runs: a child workflow,
// a signal, a cancel request. Each call has a name in the run (child-N,
// signal-N, cancel-N, numbered in the order the workflow makes the calls of
// its kind), which its decision carries as control. Cadence echoes the
// control in the Initiated event it records for the decision, and links the
// events that follow to that Initiated event: so a replay finds the call in
// the history by its name, does not decide it again, and settles its promise
// by the events of the Initiated event.

// externalOptions are the options of cs.workflow.signalExternal and
// cs.workflow.cancelExternal, as the workflow writes them.
type externalOptions struct {
	// Domain is the domain of the run; empty means the workflow's.
	Domain string `json:"domain"`
}

// signalExternal is cs.workflow.signalExternal(workflowId, runId, signalName,
// input, options): a promise that resolves once Cadence delivered the signal
// to the run, and rejects with an Error when it could not. An empty runId
// names the current run of workflowId.
func (a *activation) signalExternal(call goja.FunctionCall) goja.Value {
	a.step()
	workflowID := a.requiredString("signalExternal", "the workflow ID", call.Argument(0))
	runID := optionalString(call.Argument(1))
	signalName := a.requiredString("signalExternal", "the signal name", call.Argument(2))
	input := a.jsonArgument("signalExternal", call.Argument(3))
	opts := optionsArgument[externalOptions](a, "signalExternal", call.Argument(4))
	domain := a.domainOf("signalExternal", opts.Domain)
	id := fmt.Sprintf("signal-%d", a.signalsSent)
	a.signalsSent++
	return a.sendSignal(cadence.SignalExternalWorkflowDecision{
		Domain: domain, WorkflowID: workflowID, RunID: runID, SignalName: signalName, Input: input, Control: id,
	})
}

// cancelExternal is cs.workflow.cancelExternal(workflowId, runId, options): a
// promise that resolves once Cadence recorded the cancel request in the run,
// which then decides how to end, and rejects with an Error when it could
// not. An empty runId names the current run of workflowId.
func (a *activation) cancelExternal(call goja.FunctionCall) goja.Value {
	a.step()
	workflowID := a.requiredString("cancelExternal", "the workflow ID", call.Argument(0))
	runID := optionalString(call.Argument(1))
	opts := optionsArgument[externalOptions](a, "cancelExternal", call.Argument(2))
	domain := a.domainOf("cancelExternal", opts.Domain)
	id := fmt.Sprintf("cancel-%d", a.cancelsSent)
	a.cancelsSent++
	return a.sendCancelRequest(cadence.RequestCancelExternalWorkflowDecision{
		Domain: domain, WorkflowID: workflowID, RunID: runID, Control: id,
	})
}

// sendSignal decides a signal, unless the history has it under its name
// already, and returns the promise of its delivery. The history contradicts
// the code when the signal it has under that name had another signal name.
func (a *activation) sendSignal(d cadence.SignalExternalWorkflowDecision) goja.Value {
	if ev, ok := a.log.initiated[d.Control]; ok {
		if ev.Type != cadence.EventSignalExternalWorkflowExecutionInitiated || ev.SignalName != d.SignalName {
			a.fail(fmt.Errorf("workflow: nondeterministic signal at %s: history had %q, code sends %q", d.Control, ev.SignalName, d.SignalName))
		}
		return a.await(d.Control)
	}
	a.decisions = append(a.decisions, cadence.Decision{Type: cadence.DecisionSignalExternalWorkflowExecution, SignalExternalWorkflowExecution: &d})
	return a.await(d.Control)
}

// sendCancelRequest decides a cancel request, unless the history has it
// under its name already, and returns the promise of its delivery. The
// history contradicts the code when the request it has under that name went
// to another workflow ID.
func (a *activation) sendCancelRequest(d cadence.RequestCancelExternalWorkflowDecision) goja.Value {
	if ev, ok := a.log.initiated[d.Control]; ok {
		if ev.Type != cadence.EventRequestCancelExternalWorkflowExecutionInitiated || ev.WorkflowID != d.WorkflowID {
			a.fail(fmt.Errorf("workflow: nondeterministic cancel request at %s: history had %q, code requests %q", d.Control, ev.WorkflowID, d.WorkflowID))
		}
		return a.await(d.Control)
	}
	a.decisions = append(a.decisions, cadence.Decision{
		Type: cadence.DecisionRequestCancelExternalWorkflowExecution, RequestCancelExternalWorkflowExecution: &d,
	})
	return a.await(d.Control)
}

// domainOf is the domain that a call of api names: the run's when it names
// none or the run's, another only when the executor allows it. Any other
// domain is a TypeError: Cadence knows no tenants, so the executor decides
// which domains besides its run's a workflow may reach.
func (a *activation) domainOf(api, domain string) string {
	if domain == "" || domain == a.task.Domain {
		return a.task.Domain
	}
	if a.otherDomain == nil || !a.otherDomain(domain) {
		panic(a.rt.NewTypeError(fmt.Sprintf("%s: the domain %q is not one this workflow may use", api, domain)))
	}
	return domain
}

// isOtherRunOutcome reports whether an event says what became of a call to
// another run: the start or the end of a child, or the delivery of a signal
// or a cancel request, or the failure of either.
func isOtherRunOutcome(t cadence.EventType) bool {
	switch t {
	case cadence.EventStartChildWorkflowExecutionFailed, cadence.EventChildWorkflowExecutionStarted,
		cadence.EventChildWorkflowExecutionCompleted, cadence.EventChildWorkflowExecutionFailed,
		cadence.EventChildWorkflowExecutionCanceled, cadence.EventChildWorkflowExecutionTimedOut,
		cadence.EventChildWorkflowExecutionTerminated,
		cadence.EventExternalWorkflowExecutionSignaled, cadence.EventSignalExternalWorkflowExecutionFailed,
		cadence.EventExternalWorkflowExecutionCancelRequested, cadence.EventRequestCancelExternalWorkflowExecutionFailed:
		return true
	default:
		return false
	}
}

// endOtherRun settles the promises that the event at i of the history ends:
// the start of a child (and its result too when it could not start), the
// result of a child, or the delivery of a signal or a cancel request.
func (a *activation) endOtherRun(i int, ev cadence.HistoryEvent) error {
	id, ok := a.log.initiatedBy[ev.InitiatedEventID]
	if !ok {
		return nil
	}
	a.clock = a.log.clocks[i]
	switch ev.Type {
	case cadence.EventChildWorkflowExecutionStarted:
		return a.end(startedKey(id), ev)
	case cadence.EventStartChildWorkflowExecutionFailed:
		if err := a.end(startedKey(id), ev); err != nil {
			return err
		}
		return a.end(id, ev)
	default:
		return a.end(id, ev)
	}
}

// otherRunOutcome is how an event about another run settles the promise it
// ends: the value it resolves with, or the Error it rejects with. ok is false
// for any other event.
func (a *activation) otherRunOutcome(ev cadence.HistoryEvent) (value goja.Value, rejected, ok bool) {
	id, ok := a.log.initiatedBy[ev.InitiatedEventID]
	if !ok || !isOtherRunOutcome(ev.Type) {
		return nil, false, false
	}
	switch ev.Type {
	case cadence.EventChildWorkflowExecutionStarted:
		started := a.rt.NewObject()
		_ = started.Set("workflowId", ev.WorkflowID)
		_ = started.Set("runId", ev.RunID)
		return started, false, true
	case cadence.EventChildWorkflowExecutionCompleted:
		return a.decode(ev.Payload), false, true
	case cadence.EventExternalWorkflowExecutionSignaled, cadence.EventExternalWorkflowExecutionCancelRequested:
		return goja.Undefined(), false, true
	case cadence.EventSignalExternalWorkflowExecutionFailed, cadence.EventRequestCancelExternalWorkflowExecutionFailed:
		return a.externalError(id, ev), true, true
	default:
		// The child did not complete: it could not start, failed, was
		// canceled, timed out or was terminated.
		return a.childError(id, ev), true, true
	}
}

// externalError is the Error that a signal or a cancel request rejects with
// when Cadence could not deliver it. It names the run and carries why: kind
// "failed", and the cause Cadence gave as reason.
func (a *activation) externalError(id string, ev cadence.HistoryEvent) goja.Value {
	initiated := a.log.initiated[id]
	reason := cmp.Or(ev.Reason, "failed")
	props := map[string]any{"workflowId": initiated.WorkflowID, "runId": initiated.RunID, "kind": "failed", "reason": reason}
	if initiated.Type == cadence.EventSignalExternalWorkflowExecutionInitiated {
		props["signalName"] = initiated.SignalName
		return a.jsError(fmt.Sprintf("signal %s to workflow %s failed: %s", initiated.SignalName, initiated.WorkflowID, reason), props)
	}
	return a.jsError(fmt.Sprintf("cancel request to workflow %s failed: %s", initiated.WorkflowID, reason), props)
}

// requiredString is a string argument that a call of api requires, named
// what in the TypeError of one that is missing or empty.
func (a *activation) requiredString(api, what string, v goja.Value) string {
	if v == nil || goja.IsUndefined(v) || goja.IsNull(v) || v.String() == "" {
		panic(a.rt.NewTypeError(fmt.Sprintf("%s: %s is required", api, what)))
	}
	return v.String()
}

// optionalString is a string argument that may be left out: undefined and
// null are empty.
func optionalString(v goja.Value) string {
	if v == nil || goja.IsUndefined(v) || goja.IsNull(v) {
		return ""
	}
	return v.String()
}

// jsonArgument is the JSON of a value passed to a call of api, nothing for
// undefined and null; a value that JSON cannot hold is a TypeError.
func (a *activation) jsonArgument(api string, v goja.Value) []byte {
	raw, err := encodeJSON(v)
	if err != nil {
		panic(a.rt.NewTypeError(api + ": the input is not JSON: " + err.Error()))
	}
	return raw
}

// optionsArgument reads the options passed to a call of api; options that
// do not read are a TypeError.
func optionsArgument[T any](a *activation, api string, v goja.Value) T {
	opts, err := optionsOf[T](v.Export())
	if err != nil {
		panic(a.rt.NewTypeError(api + ": " + err.Error()))
	}
	return opts
}
