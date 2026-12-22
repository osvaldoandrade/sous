package runtime

import "github.com/dop251/goja"

// bindEnv exposes the secrets of the version to the function as
// cs.env.get(name), null for a name it does not have, so that a function
// can tell a missing secret from an empty one, and cs.env.list(), their
// names and not their values. The invoker fetches them from the configured
// secret provider (E6.01) and stamps them on the context (WithEnv), where
// the host reads them.
func bindEnv(rt *goja.Runtime, csObj *goja.Object, h *Host) error {
	envObj := rt.NewObject()
	err := setMethods(envObj, map[string]func(goja.FunctionCall) goja.Value{
		"get": func(call goja.FunctionCall) goja.Value {
			v, ok := h.EnvGet(call.Argument(0).String())
			if !ok {
				return goja.Null()
			}
			return rt.ToValue(v)
		},
		"list": func(goja.FunctionCall) goja.Value {
			return rt.ToValue(h.EnvList())
		},
	})
	if err != nil {
		return err
	}
	return csObj.Set("env", envObj)
}
