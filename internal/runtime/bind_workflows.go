package runtime

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// bindWorkflows adds to cad, the object cs.cadence, the calls of the workflow
// API of Cadence, which the host makes for the function (Host.StartWorkflow
// and the methods beside it). Each takes one object, whose members are those
// of the host contract, and answers what Cadence answered: a run as
// {workflowId, runId}, a description, or what a workflow answered, decoded
// from JSON when it is JSON and as text otherwise, null for nothing.
func bindWorkflows(ctx context.Context, rt *goja.Runtime, cad *goja.Object, h *Host, jsj *jsJSON) error {
	value := func(v any) goja.Value {
		decoded, err := jsj.value(v)
		if err != nil {
			panic(err)
		}
		return decoded
	}
	return setMethods(cad, map[string]func(goja.FunctionCall) goja.Value{
		"startWorkflow": func(call goja.FunctionCall) goja.Value {
			var start domain.WorkflowStart
			readWorkflowArgs(rt, callStartWorkflow, call.Argument(0), &start)
			run, err := h.StartWorkflow(ctx, start)
			if err != nil {
				throw(rt, err)
			}
			return value(run)
		},
		"signalWorkflow": func(call goja.FunctionCall) goja.Value {
			var signal domain.WorkflowSignal
			readWorkflowArgs(rt, callSignalWorkflow, call.Argument(0), &signal)
			if err := h.SignalWorkflow(ctx, signal); err != nil {
				throw(rt, err)
			}
			return goja.Undefined()
		},
		"signalWithStartWorkflow": func(call goja.FunctionCall) goja.Value {
			var start domain.WorkflowSignalWithStart
			readWorkflowArgs(rt, callSignalWithStartWorkflow, call.Argument(0), &start)
			run, err := h.SignalWithStartWorkflow(ctx, start)
			if err != nil {
				throw(rt, err)
			}
			return value(run)
		},
		"queryWorkflow": func(call goja.FunctionCall) goja.Value {
			var query domain.WorkflowQuery
			readWorkflowArgs(rt, callQueryWorkflow, call.Argument(0), &query)
			answer, err := h.QueryWorkflow(ctx, query)
			if err != nil {
				throw(rt, err)
			}
			return payloadValue(rt, jsj, answer)
		},
		"cancelWorkflow": func(call goja.FunctionCall) goja.Value {
			var cancel domain.WorkflowCancel
			readWorkflowArgs(rt, callCancelWorkflow, call.Argument(0), &cancel)
			if err := h.CancelWorkflow(ctx, cancel); err != nil {
				throw(rt, err)
			}
			return goja.Undefined()
		},
		"terminateWorkflow": func(call goja.FunctionCall) goja.Value {
			var terminate domain.WorkflowTerminate
			readWorkflowArgs(rt, callTerminateWorkflow, call.Argument(0), &terminate)
			if err := h.TerminateWorkflow(ctx, terminate); err != nil {
				throw(rt, err)
			}
			return goja.Undefined()
		},
		"describeWorkflow": func(call goja.FunctionCall) goja.Value {
			var run domain.WorkflowRef
			readWorkflowArgs(rt, callDescribeWorkflow, call.Argument(0), &run)
			d, err := h.DescribeWorkflow(ctx, run)
			if err != nil {
				throw(rt, err)
			}
			return value(d)
		},
		"workflowResult": func(call goja.FunctionCall) goja.Value {
			var req WorkflowResultRequest
			readWorkflowArgs(rt, callWorkflowResult, call.Argument(0), &req)
			result, err := h.WorkflowResult(ctx, req)
			if err != nil {
				throw(rt, err)
			}
			return payloadValue(rt, jsj, result)
		},
	})
}

// readWorkflowArgs reads arg, the argument of the call named call, an object
// with the members of the host contract, into args, as JSON reads them: a
// payload member, such as input, is any value JSON can hold. Any other
// argument, or a member of another type than the call takes, throws
// CS_VALIDATION_FAILED.
func readWorkflowArgs(rt *goja.Runtime, call string, arg goja.Value, args any) {
	obj, ok := arg.(*goja.Object)
	if !ok || !present(arg) {
		throw(rt, cserrors.New(cserrors.CSValidationFailed, call+" takes an object of the members of the call, such as {domain, workflowId}"))
	}
	raw, err := json.Marshal(obj.Export())
	if err == nil {
		err = json.Unmarshal(raw, args)
	}
	if err != nil {
		throw(rt, cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf("%s: its argument is not an object of the members of the call: %v", call, err)))
	}
}

// payloadValue is raw, what a workflow answered, as a cs-js function gets it:
// decoded from JSON, its objects in the order of their keys, when it is JSON;
// text otherwise, as a client that does not write JSON may have answered;
// and null for nothing.
func payloadValue(rt *goja.Runtime, jsj *jsJSON, raw []byte) goja.Value {
	if len(raw) == 0 {
		return goja.Null()
	}
	if json.Valid(raw) {
		decoded, err := jsj.text(string(raw))
		if err != nil {
			panic(err)
		}
		return decoded
	}
	return rt.ToValue(string(raw))
}
