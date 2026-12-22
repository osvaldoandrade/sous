package runtime

import (
	"context"

	"github.com/dop251/goja"
)

// bindCodeQ exposes cs.codeq.publish, which publishes as h does: on the
// topics the manifest lists, never on the platform's own.
func bindCodeQ(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, h *Host) error {
	codeqObj := rt.NewObject()
	if err := codeqObj.Set("publish", func(call goja.FunctionCall) goja.Value {
		var payload any
		if len(call.Arguments) > 1 {
			payload = call.Argument(1).Export()
		}
		if err := h.Publish(ctx, call.Argument(0).String(), payload); err != nil {
			throw(rt, err)
		}
		return goja.Undefined()
	}); err != nil {
		return err
	}
	return csObj.Set("codeq", codeqObj)
}
