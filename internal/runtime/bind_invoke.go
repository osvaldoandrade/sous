package runtime

import (
	"context"
	"maps"
	"slices"

	"github.com/dop251/goja"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// errInvokeRef refuses a ref of cs.invoke that is not a string.
var errInvokeRef = cserrors.New(cserrors.CSValidationFailed, "cs.invoke takes the ref of the function as a string, such as \"billing/charge@prod\"")

// bindInvoke exposes cs.invoke(ref, event, { timeoutMs }), a call of another
// function of the tenant that the host makes for the function (Host.Invoke).
// It answers what the called function answered, as an object whose json()
// and text() read the body; neither is a field the object is encoded with,
// so that a function may log it, or answer it as its own response.
func bindInvoke(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, h *Host, jsj *jsJSON) error {
	return csObj.Set("invoke", func(call goja.FunctionCall) goja.Value {
		ref, ok := call.Argument(0).Export().(string)
		if !ok {
			throw(rt, errInvokeRef)
		}
		req := InvokeRequest{Ref: ref, TimeoutMS: timeoutMSOption(call.Argument(2))}
		if event := call.Argument(1); present(event) {
			req.Event = event.Export()
		}
		resp, err := h.Invoke(ctx, req)
		if err != nil {
			throw(rt, err)
		}
		obj, err := invokeAnswer(rt, jsj, resp)
		if err != nil {
			throw(rt, err)
		}
		return obj
	})
}

// invokeAnswer is resp as a cs-js function gets it: its fields in one order,
// its headers sorted, and a json() whose objects keep the order of the body.
func invokeAnswer(rt *goja.Runtime, jsj *jsJSON, resp InvokeResponse) (*goja.Object, error) {
	headers := rt.NewObject()
	for _, k := range slices.Sorted(maps.Keys(resp.Headers)) {
		if err := headers.Set(k, resp.Headers[k]); err != nil {
			return nil, err
		}
	}
	obj := rt.NewObject()
	for _, field := range []struct {
		name  string
		value any
	}{
		{"activationId", resp.ActivationID},
		{"statusCode", resp.StatusCode},
		{"headers", headers},
		{"body", resp.Body},
		{"isBase64Encoded", resp.IsBase64Encoded},
	} {
		if err := obj.Set(field.name, field.value); err != nil {
			return nil, err
		}
	}
	methods := []struct {
		name string
		fn   func(goja.FunctionCall) goja.Value
	}{
		{"text", func(goja.FunctionCall) goja.Value {
			text, err := resp.Text()
			if err != nil {
				throw(rt, err)
			}
			return rt.ToValue(text)
		}},
		{"json", func(goja.FunctionCall) goja.Value {
			// JSON() says whether the body is JSON, and fails as the host
			// would; the runtime reads it again, in the order of its keys.
			value, err := resp.JSON()
			if err != nil {
				throw(rt, err)
			}
			if value == nil {
				return goja.Null()
			}
			text, err := resp.Text()
			if err != nil {
				throw(rt, err)
			}
			decoded, err := jsj.text(text)
			if err != nil {
				panic(err)
			}
			return decoded
		}},
	}
	for _, method := range methods {
		if err := obj.DefineDataProperty(method.name, rt.ToValue(method.fn), goja.FLAG_TRUE, goja.FLAG_TRUE, goja.FLAG_FALSE); err != nil {
			return nil, err
		}
	}
	return obj, nil
}

// timeoutMSOption is the timeoutMs of an options argument, or 0 when it has
// none.
func timeoutMSOption(arg goja.Value) int {
	opt, ok := arg.(*goja.Object)
	if !ok {
		return 0
	}
	if ms := opt.Get("timeoutMs"); present(ms) {
		return int(ms.ToInteger())
	}
	return 0
}
