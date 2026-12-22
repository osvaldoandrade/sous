package runtime

import (
	"context"
	"math"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// bindKV exposes cs.kv over the keys of h, which confines them to the
// tenant of the invocation and checks each call against the manifest. A
// value is stored as JSON and read back decoded; a stored value that is not
// JSON, as a cs-wasm module may store, reads as a string.
func bindKV(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, h *Host, jsj *jsJSON) error {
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
			// An object keeps the order of keys it was stored with.
			if decoded, err := jsj.text(value); err == nil {
				return decoded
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
		"incr": func(call goja.FunctionCall) goja.Value {
			by, err := incrBy(call.Argument(1))
			if err != nil {
				throw(rt, err)
			}
			sum, err := h.KVIncr(ctx, call.Argument(0).String(), by, ttlOption(call.Argument(2)))
			if err != nil {
				throw(rt, err)
			}
			return rt.ToValue(sum)
		},
		"setIf": func(call goja.FunctionCall) goja.Value {
			value := JSONString(call.Argument(1).Export())
			written, err := h.KVSetIf(ctx, call.Argument(0).String(), value, setIfCondition(call.Argument(2)), ttlOption(call.Argument(2)))
			if err != nil {
				throw(rt, err)
			}
			return rt.ToValue(written)
		},
	})
	if err != nil {
		return err
	}
	return csObj.Set("kv", kvObj)
}

// errIncrBy refuses an amount of cs.kv.incr that is not a whole number.
var errIncrBy = cserrors.New(cserrors.CSValidationFailed, "cs.kv.incr adds a whole number")

// incrBy is what cs.kv.incr adds: its argument, a whole number, or 1 when it
// has none. The host refuses a whole number out of the range of a counter.
func incrBy(arg goja.Value) (int64, error) {
	if !present(arg) {
		return 1, nil
	}
	switch n := arg.Export().(type) {
	case int64:
		return n, nil
	case float64:
		if n == math.Trunc(n) && math.Abs(n) < math.MaxInt64 {
			return int64(n), nil
		}
	}
	return 0, errIncrBy
}

// setIfCondition reads the condition of cs.kv.setIf from its options:
// ifAbsent, true to write only where the key has no value, or equals, the
// value the key must hold. The host refuses options with neither or both.
func setIfCondition(arg goja.Value) domain.KVCondition {
	var cond domain.KVCondition
	opt, ok := arg.(*goja.Object)
	if !ok {
		return cond
	}
	if absent := opt.Get("ifAbsent"); present(absent) {
		cond.Absent = absent.ToBoolean()
	}
	if equals := opt.Get("equals"); equals != nil && !goja.IsUndefined(equals) {
		expected := JSONString(equals.Export())
		cond.Equals = &expected
	}
	return cond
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
