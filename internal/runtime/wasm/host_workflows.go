package wasm

import (
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// The imports of the workflow API of Cadence: cs.cadence.startWorkflow and
// the calls beside it. Each takes the request of its call as JSON, an object
// with the members of the host contract, as a cs-js function passes them,
// and those that answer bytes take a cs_buf. The host checks every call as it
// checks those of every runtime (rt.Host.StartWorkflow and the methods beside
// it), and a call fails with a status, as every import does:
//
//   - StatusErrInvalidArg: the request is out of the memory of the module,
//     is not JSON of the members of the call, or misses one the call needs
//     (CS_VALIDATION_FAILED).
//   - StatusErrCapDenied: the domain is not one of capabilities.cadence.domains,
//     or is no longer one of the tenant's (CS_RUNTIME_CAPABILITY_DENIED).
//   - StatusErrHostFailure: Cadence refused the call or failed it:
//     CS_ALREADY_EXISTS, CS_NOT_FOUND, CS_CADENCE_QUERY_FAILED,
//     CS_CADENCE_WORKFLOW_FAILED, CS_RUNTIME_TIMEOUT or
//     CS_CADENCE_UNAVAILABLE, which cs_last_error tells apart.

// startWorkflow implements cs_cadence_start_workflow(req_ptr, req_len, out):
// it answers the run it started, {workflowId, runId}, in out.
func (b *hostBridge) startWorkflow(ctx context.Context, mod api.Module, stack []uint64) {
	stack[0] = status(b.workflowCall(ctx, mod.Memory(), stack, true, func(ctx context.Context, raw []byte) ([]byte, error) {
		start, err := workflowRequest[domain.WorkflowStart](raw)
		if err != nil {
			return nil, err
		}
		return answerJSON(b.host.StartWorkflow(ctx, start))
	}))
}

// signalWorkflow implements cs_cadence_signal_workflow(req_ptr, req_len).
func (b *hostBridge) signalWorkflow(ctx context.Context, mod api.Module, stack []uint64) {
	stack[0] = status(b.workflowCall(ctx, mod.Memory(), stack, false, func(ctx context.Context, raw []byte) ([]byte, error) {
		signal, err := workflowRequest[domain.WorkflowSignal](raw)
		if err != nil {
			return nil, err
		}
		return nil, b.host.SignalWorkflow(ctx, signal)
	}))
}

// signalWithStartWorkflow implements
// cs_cadence_signal_with_start_workflow(req_ptr, req_len, out): it answers the
// run the signal went to, {workflowId, runId}, in out.
func (b *hostBridge) signalWithStartWorkflow(ctx context.Context, mod api.Module, stack []uint64) {
	stack[0] = status(b.workflowCall(ctx, mod.Memory(), stack, true, func(ctx context.Context, raw []byte) ([]byte, error) {
		start, err := workflowRequest[domain.WorkflowSignalWithStart](raw)
		if err != nil {
			return nil, err
		}
		return answerJSON(b.host.SignalWithStartWorkflow(ctx, start))
	}))
}

// queryWorkflow implements cs_cadence_query_workflow(req_ptr, req_len, out):
// it answers the bytes the workflow answered in out, or StatusNone when it
// answered nothing.
func (b *hostBridge) queryWorkflow(ctx context.Context, mod api.Module, stack []uint64) {
	stack[0] = status(b.workflowCall(ctx, mod.Memory(), stack, true, func(ctx context.Context, raw []byte) ([]byte, error) {
		query, err := workflowRequest[domain.WorkflowQuery](raw)
		if err != nil {
			return nil, err
		}
		return b.host.QueryWorkflow(ctx, query)
	}))
}

// cancelWorkflow implements cs_cadence_cancel_workflow(req_ptr, req_len).
func (b *hostBridge) cancelWorkflow(ctx context.Context, mod api.Module, stack []uint64) {
	stack[0] = status(b.workflowCall(ctx, mod.Memory(), stack, false, func(ctx context.Context, raw []byte) ([]byte, error) {
		cancel, err := workflowRequest[domain.WorkflowCancel](raw)
		if err != nil {
			return nil, err
		}
		return nil, b.host.CancelWorkflow(ctx, cancel)
	}))
}

// terminateWorkflow implements cs_cadence_terminate_workflow(req_ptr,
// req_len).
func (b *hostBridge) terminateWorkflow(ctx context.Context, mod api.Module, stack []uint64) {
	stack[0] = status(b.workflowCall(ctx, mod.Memory(), stack, false, func(ctx context.Context, raw []byte) ([]byte, error) {
		terminate, err := workflowRequest[domain.WorkflowTerminate](raw)
		if err != nil {
			return nil, err
		}
		return nil, b.host.TerminateWorkflow(ctx, terminate)
	}))
}

// describeWorkflow implements cs_cadence_describe_workflow(req_ptr, req_len,
// out): it answers the description of the run in out.
func (b *hostBridge) describeWorkflow(ctx context.Context, mod api.Module, stack []uint64) {
	stack[0] = status(b.workflowCall(ctx, mod.Memory(), stack, true, func(ctx context.Context, raw []byte) ([]byte, error) {
		run, err := workflowRequest[domain.WorkflowRef](raw)
		if err != nil {
			return nil, err
		}
		return answerJSON(b.host.DescribeWorkflow(ctx, run))
	}))
}

// workflowResult implements cs_cadence_workflow_result(req_ptr, req_len,
// out): it answers the bytes the run completed with in out, or StatusNone
// when it completed with nothing.
func (b *hostBridge) workflowResult(ctx context.Context, mod api.Module, stack []uint64) {
	stack[0] = status(b.workflowCall(ctx, mod.Memory(), stack, true, func(ctx context.Context, raw []byte) ([]byte, error) {
		req, err := workflowRequest[rt.WorkflowResultRequest](raw)
		if err != nil {
			return nil, err
		}
		return b.host.WorkflowResult(ctx, req)
	}))
}

// workflowCall serves a call of the workflow API: stack holds the address and
// the length of its request and, when it answers, the address of the cs_buf
// of its answer, which is checked before anything is done. call makes the
// call with the bytes of the request; a call that answers no bytes answers
// StatusNone.
func (b *hostBridge) workflowCall(ctx context.Context, mem api.Memory, stack []uint64, answers bool, call func(context.Context, []byte) ([]byte, error)) int32 {
	reqPtr, reqLen := api.DecodeU32(stack[0]), api.DecodeU32(stack[1])
	var out uint32
	if answers {
		out = api.DecodeU32(stack[2])
		if err := openResult(mem, out); err != nil {
			return b.failed(err)
		}
	}
	raw, err := readArg(mem, "the request of the call", reqPtr, reqLen)
	if err != nil {
		return b.failed(err)
	}
	callCtx := b.withCallContext(ctx)
	answer, err := call(callCtx, raw)
	if err != nil {
		return b.failed(err)
	}
	if !answers {
		return StatusOK
	}
	if len(answer) == 0 {
		return StatusNone
	}
	if err := b.give(callCtx, mem, out, answer); err != nil {
		return b.failed(err)
	}
	return StatusOK
}

// workflowRequest reads raw, the request of a call of the workflow API, into
// the members of the call. Bytes that are not a JSON object of them are an
// argument the host cannot take.
func workflowRequest[R any](raw []byte) (R, error) {
	var r R
	if err := json.Unmarshal(raw, &r); err != nil {
		return r, cserrors.Wrap(cserrors.CSValidationFailed, "the request is not a JSON object of the members of the call", err)
	}
	return r, nil
}

// answerJSON is what a call answered, as JSON.
func answerJSON(v any, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, cserrors.Wrap(cserrors.CSInternal, "the answer of the call is not JSON", err)
	}
	return raw, nil
}
