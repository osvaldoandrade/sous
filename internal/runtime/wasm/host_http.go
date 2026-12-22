package wasm

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	"github.com/tetratelabs/wazero/api"

	"github.com/osvaldoandrade/sous/internal/observability"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// wasmHTTPRequest mirrors the shape cs-js publishers pass to
// cs.http.fetch's options bag, with the addition of an explicit url
// field. The guest constructs the JSON; the host validates it.
type wasmHTTPRequest struct {
	URL             string            `json:"url"`
	Method          string            `json:"method,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
	Body            string            `json:"body,omitempty"`
	IsBase64Encoded bool              `json:"isBase64Encoded,omitempty"`
	TimeoutMS       int               `json:"timeoutMs,omitempty"`
}

// httpFetch implements cs.http.fetch. The request is encoded by the
// guest as a JSON document with the same shape as the cs-js
// `{ url, method, headers, body, timeoutMs }` options object.
// The response, when present, is encoded back as JSON matching the
// cs-js `{ status, headers, body, isBase64Encoded }` envelope. A request
// that cannot be made, or is refused, answers 0.
func (b *hostBridge) httpFetch(ctx context.Context, mod api.Module, stack []uint64) {
	reqPtr := api.DecodeU32(stack[0])
	reqLen := api.DecodeU32(stack[1])
	stack[0] = 0

	mem := mod.Memory()
	raw, err := ReadMemory(mem, reqPtr, reqLen)
	if err != nil {
		return
	}
	var req wasmHTTPRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return
	}
	callCtx := b.withCallContext(ctx)
	envelope, ok := b.fetch(callCtx, req)
	if !ok {
		return
	}
	out, err := json.Marshal(envelope)
	if err != nil {
		return
	}
	packed, err := WriteToGuest(callCtx, b.alloc(), mem, out)
	if err != nil {
		return
	}
	stack[0] = packed
}

// fetch makes the request the guest asked for, under the same checks as
// cs-js (rt.HostCheck), and returns the response envelope.
func (b *hostBridge) fetch(ctx context.Context, req wasmHTTPRequest) (map[string]any, bool) {
	u, err := url.Parse(req.URL)
	if err != nil {
		return nil, false
	}
	checkHost := rt.HostCheck(ctx, b.caps.HTTP.AllowHosts, b.denyLocal)
	if err := checkHost(u.Hostname()); err != nil {
		return nil, false
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, false
	}

	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	reqCtx, cancel := context.WithTimeout(ctx, rt.FetchTimeout(b.caps.HTTP.TimeoutMS, req.TimeoutMS))
	defer cancel()

	body := req.Body
	if req.IsBase64Encoded {
		decoded, decErr := base64.StdEncoding.DecodeString(body)
		if decErr == nil {
			body = string(decoded)
		}
	}

	httpReq, err := http.NewRequestWithContext(reqCtx, strings.ToUpper(method), req.URL, strings.NewReader(body))
	if err != nil {
		return nil, false
	}
	for k, v := range req.Headers {
		httpReq.Header.Set(k, v)
	}
	// The parent activation goes to the installation's gateway only, as
	// from cs-js: see rt.FetchClient.
	observability.InjectParentHeader(ctx, httpReq)
	resp, err := rt.FetchClient(b.http, checkHost).Do(httpReq)
	if err != nil {
		return nil, false
	}
	defer func() { _ = resp.Body.Close() }()
	envelope, err := rt.ReadFetchResponse(resp)
	if err != nil {
		return nil, false
	}
	return envelope, true
}
