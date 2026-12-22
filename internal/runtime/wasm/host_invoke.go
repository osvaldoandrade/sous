package wasm

import (
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// invoke implements cs.invoke: cs_invoke(req_ptr, req_len, out). The guest
// passes the call as JSON with the shape of rt.InvokeRequest, {ref, event,
// timeoutMs}, as a cs-js function passes its arguments, and on StatusOK
// finds what the called function answered in the buffer at out, as JSON
// with the shape of rt.InvokeResponse, {activationId, statusCode, headers,
// body, isBase64Encoded}: an HTTP response by the response rule, which the
// module may answer as its own. A call that cannot be made, is refused or
// fails returns a status, and cs_last_error says why; a called function
// that failed with a code it chose makes the failure CS_INVOKE_FAILED,
// which carries that failure (lastFailure.FunctionError).
func (b *hostBridge) invoke(ctx context.Context, mod api.Module, stack []uint64) {
	reqPtr, reqLen, out := api.DecodeU32(stack[0]), api.DecodeU32(stack[1]), api.DecodeU32(stack[2])
	stack[0] = status(b.invokeCall(ctx, mod.Memory(), reqPtr, reqLen, out))
}

func (b *hostBridge) invokeCall(ctx context.Context, mem api.Memory, reqPtr, reqLen, out uint32) int32 {
	if err := openResult(mem, out); err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	raw, err := readArg(mem, "the call", reqPtr, reqLen)
	if err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	var req rt.InvokeRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return b.failed(cserrors.Wrap(cserrors.CSValidationFailed, "the call is not a JSON object of a call", err), cserrors.CSValidationFailed)
	}
	callCtx := b.withCallContext(ctx)
	resp, err := b.host.Invoke(callCtx, req)
	if err != nil {
		return b.failed(err, cserrors.CSInvokeFailed)
	}
	answer, err := json.Marshal(resp)
	if err == nil {
		err = b.give(callCtx, mem, out, answer)
	}
	if err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	return StatusOK
}
