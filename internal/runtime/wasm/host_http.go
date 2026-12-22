package wasm

import (
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// httpFetch implements cs.http.fetch as the first version of the ABI does.
// The request is encoded by the guest as a JSON document with the shape of
// rt.FetchRequest, the same `{ url, method, headers, body, isBase64Encoded,
// timeoutMs }` a cs-js function passes. The response, when present, is
// encoded back as JSON matching the cs-js `{ status, headers, body,
// isBase64Encoded }` envelope (rt.FetchResponse). A request that cannot be
// made, or is refused, answers 0, and cs_last_error says why.
func (b *hostBridge) httpFetch(ctx context.Context, mod api.Module, stack []uint64) {
	reqPtr := api.DecodeU32(stack[0])
	reqLen := api.DecodeU32(stack[1])
	stack[0] = 0

	mem := mod.Memory()
	callCtx := b.withCallContext(ctx)
	out, err := b.fetch(callCtx, mem, reqPtr, reqLen)
	if err != nil {
		b.failed(err, cserrors.CSHTTPFetchFailed)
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

// httpFetch2 implements cs.http.fetch with a status: cs_http_fetch2(req_ptr,
// req_len, out) takes the request as httpFetch does, and on StatusOK writes
// the response, as JSON, to the buffer at out.
func (b *hostBridge) httpFetch2(ctx context.Context, mod api.Module, stack []uint64) {
	reqPtr, reqLen, out := api.DecodeU32(stack[0]), api.DecodeU32(stack[1]), api.DecodeU32(stack[2])
	stack[0] = status(b.httpFetch2Call(ctx, mod.Memory(), reqPtr, reqLen, out))
}

func (b *hostBridge) httpFetch2Call(ctx context.Context, mem api.Memory, reqPtr, reqLen, out uint32) int32 {
	if err := openResult(mem, out); err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	callCtx := b.withCallContext(ctx)
	res, err := b.fetch(callCtx, mem, reqPtr, reqLen)
	if err != nil {
		return b.failed(err, cserrors.CSHTTPFetchFailed)
	}
	if err := b.give(callCtx, mem, out, res); err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	return StatusOK
}

// fetch makes the request the module wrote at reqPtr and returns the
// response as JSON.
func (b *hostBridge) fetch(ctx context.Context, mem api.Memory, reqPtr, reqLen uint32) ([]byte, error) {
	raw, err := readArg(mem, "the request", reqPtr, reqLen)
	if err != nil {
		return nil, err
	}
	var req rt.FetchRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, cserrors.Wrap(cserrors.CSValidationFailed, "the request is not a JSON object of a request", err)
	}
	resp, err := b.host.Fetch(ctx, req)
	if err != nil {
		return nil, err
	}
	return json.Marshal(resp)
}
