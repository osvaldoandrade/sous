package runtime

import (
	"context"
	"encoding/json"

	"github.com/dop251/goja"
)

// bindKV exposes cs.kv over the keys of h, which confines them to the
// tenant of the invocation and checks each call against the manifest. A
// value is stored as JSON and read back decoded; a stored value that is not
// JSON, as a cs-wasm module may store, reads as a string.
func bindKV(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, h *Host) error {
	kvObj := rt.NewObject()
	err := setMethods(kvObj, map[string]func(goja.FunctionCall) goja.Value{
		"get": func(call goja.FunctionCall) goja.Value {
			value, found, err := h.KVGet(ctx, call.Argument(0).String())
			if err != nil {
				throw(rt, err)
			}
			if !found {
				return goja.Null()
			}
			var decoded any
			if json.Unmarshal([]byte(value), &decoded) == nil {
				return rt.ToValue(decoded)
			}
			return rt.ToValue(value)
		},
		"set": func(call goja.FunctionCall) goja.Value {
			value := JSONString(call.Argument(1).Export())
			if err := h.KVSet(ctx, call.Argument(0).String(), value, ttlOption(call.Argument(2))); err != nil {
				throw(rt, err)
			}
			return goja.Undefined()
		},
		"del": func(call goja.FunctionCall) goja.Value {
			if err := h.KVDel(ctx, call.Argument(0).String()); err != nil {
				throw(rt, err)
			}
			return goja.Undefined()
		},
	})
	if err != nil {
		return err
	}
	return csObj.Set("kv", kvObj)
}

// ttlOption is the ttlSeconds of an options argument, or 0 when it has none.
func ttlOption(arg goja.Value) int {
	opt, ok := arg.(*goja.Object)
	if !ok {
		return 0
	}
	if seconds := opt.Get("ttlSeconds"); present(seconds) {
		return int(seconds.ToInteger())
	}
	return 0
}
