package wasm

import (
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// httpFetch implements cs.http.fetch. The request is encoded by the guest
// as a JSON document with the shape of rt.FetchRequest, the same
// `{ url, method, headers, body, isBase64Encoded, timeoutMs }` a cs-js
// function passes. The response, when present, is encoded back as JSON
// matching the cs-js `{ status, headers, body, isBase64Encoded }` envelope
// (rt.FetchResponse). A request that cannot be made, or is refused,
// answers 0.
func (b *hostBridge) httpFetch(ctx context.Context, mod api.Module, stack []uint64) {
	reqPtr := api.DecodeU32(stack[0])
	reqLen := api.DecodeU32(stack[1])
	stack[0] = 0

	mem := mod.Memory()
	raw, err := ReadMemory(mem, reqPtr, reqLen)
	if err != nil {
		return
	}
	var req rt.FetchRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return
	}
	callCtx := b.withCallContext(ctx)
	resp, err := b.host.Fetch(callCtx, req)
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
