package runtime

import (
	"context"
	"encoding/json"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// bindKV exposes cs.kv. kv is already confined to the invoking tenant (see
// ScopeKV); the manifest prefixes only narrow access inside that tenant.
func (r *Runner) bindKV(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, caps domain.ManifestKVCaps, kv TenantKV) error {
	check := KVCheck(caps)

	kvObj := rt.NewObject()
	if err := kvObj.Set("get", func(call goja.FunctionCall) goja.Value {
		key := call.Argument(0).String()
		if err := check("get", key); err != nil {
			panic(rt.NewGoError(err))
		}
		value, err := kv.Get(ctx, key)
		if err != nil {
			panic(rt.NewGoError(err))
		}
		if value == "" {
			return goja.Null()
		}
		var decoded any
		if json.Unmarshal([]byte(value), &decoded) == nil {
			return rt.ToValue(decoded)
		}
		return rt.ToValue(value)
	}); err != nil {
		return err
	}
	if err := kvObj.Set("set", func(call goja.FunctionCall) goja.Value {
		key := call.Argument(0).String()
		if err := check("set", key); err != nil {
			panic(rt.NewGoError(err))
		}
		value := JSONString(call.Argument(1).Export())
		ttl := 0
		if len(call.Arguments) >= 3 {
			if opt, ok := call.Argument(2).(*goja.Object); ok {
				if seconds := opt.Get("ttlSeconds"); seconds != nil {
					ttl = int(seconds.ToInteger())
				}
			}
		}
		if err := kv.Set(ctx, key, value, ttl); err != nil {
			panic(rt.NewGoError(err))
		}
		return goja.Undefined()
	}); err != nil {
		return err
	}
	if err := kvObj.Set("del", func(call goja.FunctionCall) goja.Value {
		key := call.Argument(0).String()
		if err := check("del", key); err != nil {
			panic(rt.NewGoError(err))
		}
		if err := kv.Del(ctx, key); err != nil {
			panic(rt.NewGoError(err))
		}
		return goja.Undefined()
	}); err != nil {
		return err
	}
	return csObj.Set("kv", kvObj)
}
