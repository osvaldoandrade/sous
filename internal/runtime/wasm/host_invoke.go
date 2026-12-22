package wasm

import (
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// invoke implements cs.invoke. The guest passes the call as JSON with the
// shape of rt.InvokeRequest, {ref, event, timeoutMs}, as a cs-js function
// passes its arguments, and gets back what the called function answered as
// JSON with the shape of rt.InvokeResponse, {activationId, statusCode,
// headers, body, isBase64Encoded}. A call that cannot be made, is refused or
// fails, the called function failing among them, answers 0, and
// cs_last_error says why.
func (b *hostBridge) invoke(ctx context.Context, mod api.Module, stack []uint64) {
	reqPtr := api.DecodeU32(stack[0])
	reqLen := api.DecodeU32(stack[1])
	stack[0] = 0

	mem := mod.Memory()
	raw, err := readArg(mem, "the call", reqPtr, reqLen)
	if err != nil {
		b.failed(err, cserrors.CSValidationFailed)
		return
	}
	var req rt.InvokeRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		b.failed(cserrors.Wrap(cserrors.CSValidationFailed, "the call is not a JSON object of a call", err), cserrors.CSValidationFailed)
		return
	}
	callCtx := b.withCallContext(ctx)
	resp, err := b.host.Invoke(callCtx, req)
	if err != nil {
		b.failed(err, cserrors.CSInvokeFailed)
		return
	}
	out, err := json.Marshal(resp)
	if err != nil {
		b.failed(err, cserrors.CSInvokeFailed)
		return
	}
	packed, err := WriteToGuest(callCtx, b.alloc(), mem, out)
	if err != nil {
		endIfFailed(err)
		b.failed(err, cserrors.CSValidationFailed)
		return
	}
	stack[0] = packed
}
