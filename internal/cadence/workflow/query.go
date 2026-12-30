package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// stackTraceQuery is the query type the Cadence tools send to learn what a run
// waits for (the stack command of the Cadence CLI, the stack trace of its web
// UI). Every workflow answers it; none may set a handler for it.
const stackTraceQuery = "__stack_trace"

// queryable are the calls of the workflow API that neither decide nor wait:
// the only ones a query handler may make. Any other call, of what the API has
// now or gains later, throws in a handler.
var queryable = map[string]bool{"now": true, "random": true, "setQueryHandler": true, "isCancelRequested": true, "searchAttributes": true}

// queryState is what an activation keeps for queries: the handlers the
// workflow set, and whether one runs.
type queryState struct {
	// handlers are the handlers the workflow set, by query type.
	handlers map[string]goja.Callable
	// answering says a handler runs.
	answering bool
	// outOfTime says a handler ran past the executor's time limit: the
	// handlers of the queries after it do not run.
	outOfTime bool
}

// guarded is fn, the call name of the workflow API, made to throw while a
// query handler runs, unless the call is queryable.
func (a *activation) guarded(name string, fn func(goja.FunctionCall) goja.Value) func(goja.FunctionCall) goja.Value {
	if queryable[name] {
		return fn
	}
	return func(call goja.FunctionCall) goja.Value {
		if a.query.answering {
			panic(a.rt.NewTypeError(name + ": a query handler may not decide or wait"))
		}
		return fn(call)
	}
}

// setQueryHandler is cs.workflow.setQueryHandler(queryType, fn): the run
// answers the queries of that type with what fn returns for their arguments,
// as JSON. A later call for the same type replaces fn. The query types that
// start with "__" are Cadence's.
func (a *activation) setQueryHandler(call goja.FunctionCall) goja.Value {
	queryType, ok := call.Argument(0).Export().(string)
	if !ok || queryType == "" {
		panic(a.rt.NewTypeError("setQueryHandler: the query type must be a string"))
	}
	if strings.HasPrefix(queryType, "__") {
		panic(a.rt.NewTypeError(fmt.Sprintf("setQueryHandler: %q: the query types that start with __ are Cadence's, as %s is", queryType, stackTraceQuery)))
	}
	fn, ok := goja.AssertFunction(call.Argument(1))
	if !ok {
		panic(a.rt.NewTypeError("setQueryHandler: the handler must be a function"))
	}
	if a.query.handlers == nil {
		a.query.handlers = map[string]goja.Callable{}
	}
	a.query.handlers[queryType] = fn
	return goja.Undefined()
}

// answerQueries answers the queries of task once the history is replayed: the
// query of a query task, and those Cadence attached to a decision task, in
// the order of their IDs. ended says whether the workflow function has ended,
// in which case the run waits for nothing.
func (a *activation) answerQueries(task *cadence.DecisionTask, ended bool, res *Result) {
	if task.Query != nil {
		res.QueryResult = a.answer(*task.Query, ended)
	}
	if len(task.Queries) == 0 {
		return
	}
	res.QueryResults = make(map[string]cadence.QueryResult, len(task.Queries))
	for _, id := range slices.Sorted(maps.Keys(task.Queries)) {
		res.QueryResults[id] = a.answer(task.Queries[id], ended)
	}
}

// answer runs the handler of a query and returns its answer: what the handler
// returned, as JSON, or why there is none.
func (a *activation) answer(q cadence.Query, ended bool) cadence.QueryResult {
	if q.Type == stackTraceQuery {
		return encodeAnswer(q.Type, a.stackTrace(ended))
	}
	handler, ok := a.query.handlers[q.Type]
	if !ok {
		return cadence.QueryResult{Error: fmt.Sprintf("unknown query type %q; the workflow answers %s", q.Type, strings.Join(a.queryTypes(), ", "))}
	}
	if a.query.outOfTime {
		return cadence.QueryResult{Error: fmt.Sprintf("query %q not run: %v", q.Type, errTooLong)}
	}
	a.query.answering = true
	val, err := handler(goja.Undefined(), a.decode(q.Args))
	a.query.answering = false
	if err != nil {
		return a.handlerFailed(q.Type, err)
	}
	if p, ok := val.Export().(*goja.Promise); ok {
		switch p.State() {
		case goja.PromiseStateFulfilled:
			val = p.Result()
		case goja.PromiseStateRejected:
			return cadence.QueryResult{Error: fmt.Sprintf("query %q failed: %s", q.Type, p.Result().String())}
		default:
			return cadence.QueryResult{Error: fmt.Sprintf("query %q failed: its handler returned a promise that did not settle; a handler answers at once", q.Type)}
		}
	}
	return encodeAnswer(q.Type, val.Export())
}

// handlerFailed is the answer of a handler that threw err, or that the time
// limit stopped, which stops the handlers of the queries after it too.
func (a *activation) handlerFailed(queryType string, err error) cadence.QueryResult {
	var thrown *goja.Exception
	var interrupted *goja.InterruptedError
	reason := err.Error()
	switch {
	case errors.As(err, &thrown):
		reason = thrown.Value().String()
	case errors.As(err, &interrupted):
		a.query.outOfTime = true
		reason = fmt.Sprint(interrupted.Value())
	}
	return cadence.QueryResult{Error: fmt.Sprintf("query %q failed: %s", queryType, reason)}
}

// encodeAnswer is the answer to a query of queryType that is v, as JSON.
func encodeAnswer(queryType string, v any) cadence.QueryResult {
	encoded, err := json.Marshal(v)
	if err != nil {
		return cadence.QueryResult{Error: fmt.Sprintf("query %q failed: its answer is not JSON: %v", queryType, err)}
	}
	return cadence.QueryResult{Answer: encoded}
}

// queryTypes are the query types the run answers, sorted.
func (a *activation) queryTypes() []string {
	types := append(slices.Collect(maps.Keys(a.query.handlers)), stackTraceQuery)
	slices.Sort(types)
	return types
}

// stackTrace is the answer to stackTraceQuery: what the run waits for, one
// line each, sorted. A line names what the history has not ended yet, by its
// ID (an activity or a local activity with its type, a timer, or whatever
// else the workflow awaits by an ID), a signal the workflow waits for, by its
// name, or the request to cancel the run. A run whose function has ended
// waits for nothing.
func (a *activation) stackTrace(ended bool) string {
	if ended {
		return ""
	}
	lines := make([]string, 0, len(a.waiting)+len(a.signalWaiters)+len(a.cancelWaiters))
	for id := range a.waiting {
		lines = append(lines, a.waitingFor(id))
	}
	for name, waits := range a.signalWaiters {
		for range waits {
			lines = append(lines, "signal "+name)
		}
	}
	for range a.cancelWaiters {
		lines = append(lines, "the request to cancel the run")
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

// waitingFor describes what id names: an activity, with its type, a timer, a
// child workflow or its start, with the child's type, or a signal or a cancel
// request sent to another run, with the run, as the history or a decision of
// this task says, or a local activity that has not ended, with its type; id
// alone for anything else.
func (a *activation) waitingFor(id string) string {
	for _, req := range a.asked {
		if req.ID == id {
			return "local activity " + id + " (" + req.ActivityType + ")"
		}
	}
	if ev, ok := a.log.scheduled[id]; ok {
		return "activity " + id + " (" + ev.ActivityType + ")"
	}
	if a.log.timers[id] {
		return "timer " + id
	}
	if child, ok := strings.CutSuffix(id, "/started"); ok {
		return "the start of " + a.waitingFor(child)
	}
	if ev, ok := a.log.initiated[id]; ok {
		return otherRun(id, ev.Type, ev.WorkflowType, ev.SignalName, ev.WorkflowID)
	}
	for _, d := range a.decisions {
		switch {
		case d.ScheduleActivityTask != nil && d.ScheduleActivityTask.ActivityID == id:
			return "activity " + id + " (" + d.ScheduleActivityTask.ActivityType + ")"
		case d.StartTimer != nil && d.StartTimer.TimerID == id:
			return "timer " + id
		case d.StartChildWorkflowExecution != nil && d.StartChildWorkflowExecution.Control == id:
			return otherRun(id, cadence.EventStartChildWorkflowExecutionInitiated, d.StartChildWorkflowExecution.WorkflowType, "", "")
		case d.SignalExternalWorkflowExecution != nil && d.SignalExternalWorkflowExecution.Control == id:
			s := d.SignalExternalWorkflowExecution
			return otherRun(id, cadence.EventSignalExternalWorkflowExecutionInitiated, "", s.SignalName, s.WorkflowID)
		case d.RequestCancelExternalWorkflowExecution != nil && d.RequestCancelExternalWorkflowExecution.Control == id:
			return otherRun(id, cadence.EventRequestCancelExternalWorkflowExecutionInitiated, "", "", d.RequestCancelExternalWorkflowExecution.WorkflowID)
		}
	}
	return id
}

// otherRun describes a call of the workflow to another run, by the event that
// starts it: a child workflow, with its type, a signal, with its name and the
// run it goes to, or a cancel request, with the run.
func otherRun(id string, initiated cadence.EventType, workflowType, signalName, workflowID string) string {
	switch initiated {
	case cadence.EventStartChildWorkflowExecutionInitiated:
		return "child workflow " + id + " (" + workflowType + ")"
	case cadence.EventSignalExternalWorkflowExecutionInitiated:
		return "signal " + id + " (" + signalName + ") to " + workflowID
	case cadence.EventRequestCancelExternalWorkflowExecutionInitiated:
		return "cancel request " + id + " to " + workflowID
	default:
		return id
	}
}
