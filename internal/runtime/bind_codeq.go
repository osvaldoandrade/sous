package runtime

import (
	"context"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// bindCodeQ exposes cs.codeq.publish. A function publishes only on the topics
// its manifest lists, and never on the platform's own.
func (r *Runner) bindCodeQ(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, caps domain.ManifestCodeQCaps, tenant string) error {
	codeqObj := rt.NewObject()
	if err := codeqObj.Set("publish", func(call goja.FunctionCall) goja.Value {
		topic := call.Argument(0).String()
		// The platform namespace is checked before the manifest list so a
		// wildcard such as "*" can never open it.
		if IsReservedTopic(topic) {
			panic(rt.NewGoError(cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic is reserved for the platform")))
		}
		if !TopicAllowed(caps.PublishTopics, topic) {
			panic(rt.NewGoError(cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic not allowed")))
		}
		var payload any
		if len(call.Arguments) > 1 {
			payload = call.Argument(1).Export()
		}
		if err := r.codeq.Publish(ctx, tenant, topic, payload); err != nil {
			panic(rt.NewGoError(err))
		}
		return goja.Undefined()
	}); err != nil {
		return err
	}
	return csObj.Set("codeq", codeqObj)
}
