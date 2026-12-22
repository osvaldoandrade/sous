package runtime

import (
	"context"
	"fmt"
	"strings"

	"github.com/dop251/goja"
)

// bindHTTP exposes cs.http.fetch(url, options), a request the host makes
// for the function (Host.Fetch). The tenant's egress policy is the one on
// ctx, current when the invocation was dispatched.
func bindHTTP(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, h *Host) error {
	httpObj := rt.NewObject()
	if err := httpObj.Set("fetch", func(call goja.FunctionCall) goja.Value {
		req := readFetchOptions(rt, call.Argument(1))
		req.URL = call.Argument(0).String()
		resp, err := h.Fetch(ctx, req)
		if err != nil {
			throw(rt, err)
		}
		return rt.ToValue(resp.Value())
	}); err != nil {
		return err
	}
	return csObj.Set("http", httpObj)
}

// readFetchOptions reads the options argument of cs.http.fetch: method,
// headers, body and timeoutMs, any of them or none. What is missing,
// undefined or null keeps its default: GET, no headers, no body.
func readFetchOptions(rt *goja.Runtime, arg goja.Value) FetchRequest {
	req := FetchRequest{Headers: map[string]string{}}
	if !present(arg) {
		return req
	}
	obj := arg.ToObject(rt)
	if m := obj.Get("method"); present(m) {
		req.Method = strings.ToUpper(m.String())
	}
	if b := obj.Get("body"); present(b) {
		req.Body = b.String()
	}
	if h := obj.Get("headers"); present(h) {
		if exported, ok := h.Export().(map[string]any); ok {
			for k, v := range exported {
				req.Headers[k] = fmt.Sprintf("%v", v)
			}
		}
	}
	if t := obj.Get("timeoutMs"); present(t) {
		req.TimeoutMS = int(t.ToInteger())
	}
	return req
}

// present reports whether v holds a value. goja gives nil for a property an
// object does not have, which is neither undefined nor null.
func present(v goja.Value) bool {
	return v != nil && !goja.IsUndefined(v) && !goja.IsNull(v)
}
