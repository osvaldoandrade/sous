package wasm

import (
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// invoke implements cs.invoke. The guest passes the call as JSON with the
// shape of rt.InvokeRequest, {ref, event, timeoutMs}, as a cs-js function
// passes its arguments, and gets back what the called function answered as
// JSON with the shape of rt.InvokeResponse, {activationId, statusCode,
// headers, body, isBase64Encoded}. A call that cannot be made, is refused or
// fails, the called function failing among them, answers 0.
func (b *hostBridge) invoke(ctx context.Context, mod api.Module, stack []uint64) {
	reqPtr := api.DecodeU32(stack[0])
	reqLen := api.DecodeU32(stack[1])
	stack[0] = 0

	mem := mod.Memory()
	raw, err := ReadMemory(mem, reqPtr, reqLen)
	if err != nil {
		return
	}
	var req rt.InvokeRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return
	}
	callCtx := b.withCallContext(ctx)
	resp, err := b.host.Invoke(callCtx, req)
	if err != nil {
		return
	}
	out, err := json.Marshal(resp)
	if err != nil {
		return
	}
	packed, err := WriteToGuest(callCtx, b.alloc(), mem, out)
	if err != nil {
		return
	}
	stack[0] = packed
}
