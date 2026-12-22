package runtime

import "github.com/dop251/goja"

// bindLog exposes cs.log.info, cs.log.warn and cs.log.error, each a line of
// the log of h.
func bindLog(rt *goja.Runtime, csObj *goja.Object, h *Host) error {
	logObj := rt.NewObject()
	for _, level := range []string{LogInfo, LogWarn, LogError} {
		if err := logObj.Set(level, func(call goja.FunctionCall) goja.Value {
			var v any
			if len(call.Arguments) > 0 {
				v = call.Argument(0).Export()
			}
			h.Log(level, v)
			return goja.Undefined()
		}); err != nil {
			return err
		}
	}
	return csObj.Set("log", logObj)
}

// setMethods sets each function of methods on obj under its name.
func setMethods(obj *goja.Object, methods map[string]func(goja.FunctionCall) goja.Value) error {
	for name, fn := range methods {
		if err := obj.Set(name, fn); err != nil {
			return err
		}
	}
	return nil
}
