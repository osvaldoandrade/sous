package runtime

import (
	"context"

	"github.com/dop251/goja"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// CadenceProvider records the heartbeats of the Cadence activities functions
// run as. Any process may record the heartbeat of any activity: the token of
// its task is all Cadence needs. The client of the Cadence frontend is one;
// the invoker passes it through internal/cadence.Heartbeats, which bounds how
// many heartbeats of each task go out a second.
type CadenceProvider interface {
	// RecordActivityTaskHeartbeat records details as the progress of the
	// activity of taskToken, and reports whether the workflow requested its
	// cancellation.
	RecordActivityTaskHeartbeat(ctx context.Context, taskToken, details []byte) (cancelRequested bool, err error)
}

// bindCadence exposes cs.cadence. A cs-js function runs as an activity, if at
// all: it may send heartbeats (Host.Heartbeat), and may not schedule
// activities. Any function may start and talk to the workflows of the
// domains of its manifest (bindWorkflows).
func bindCadence(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, h *Host, jsj *jsJSON) error {
	cad := rt.NewObject()
	if err := bindWorkflows(ctx, rt, cad, h, jsj); err != nil {
		return err
	}
	if err := cad.Set("heartbeat", func(call goja.FunctionCall) goja.Value {
		var details any
		if value := call.Argument(0); present(value) {
			details = value.Export()
		}
		if err := h.Heartbeat(ctx, details); err != nil {
			throw(rt, err)
		}
		return goja.Undefined()
	}); err != nil {
		return err
	}
	// cs.cadence.scheduleActivity is a workflow-only API. A function running
	// on the invoker (an activity) has no decision task to attach a decision
	// to, so it gets a typed capability-denied error instead of an
	// undefined-method TypeError. The real binding lives in the workflow
	// executor (internal/cadence/workflow), in its own goja runtime.
	if err := cad.Set("scheduleActivity", func(goja.FunctionCall) goja.Value {
		throw(rt, cserrors.New(cserrors.CSRuntimeCapDenied, "cs.cadence.scheduleActivity is available only inside Cadence workflows (manifest cadence.kind == \"workflow\")"))
		return goja.Undefined()
	}); err != nil {
		return err
	}
	return csObj.Set("cadence", cad)
}
