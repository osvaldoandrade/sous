package runtime

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/domain"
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

// ErrorTypeActivityCanceled is the error type of a Cadence activity whose
// function ended on the cancellation a heartbeat reported. The poller answers
// such an activity as canceled.
const ErrorTypeActivityCanceled = "ActivityCanceled"

// errActivityCanceled is what cs.cadence.heartbeat throws once the workflow
// requested the cancellation of the activity.
var errActivityCanceled = &Error{
	Code: cserrors.CSCadenceCanceled,
	Type: ErrorTypeActivityCanceled,
	Err:  errors.New("the workflow requested the cancellation of this activity"),
}

// bindCadence exposes cs.cadence. A cs-js function runs as an activity, if at
// all: it may send heartbeats, and may not schedule activities.
func (r *Runner) bindCadence(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, req domain.InvocationRequest) error {
	cad := rt.NewObject()
	if err := cad.Set("heartbeat", func(call goja.FunctionCall) goja.Value {
		if err := r.heartbeat(ctx, req, call.Argument(0)); err != nil {
			panic(rt.NewGoError(err))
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
		panic(rt.NewGoError(cserrors.New(cserrors.CSRuntimeCapDenied, "cs.cadence.scheduleActivity is available only inside Cadence workflows (manifest cadence.kind == \"workflow\")")))
	}); err != nil {
		return err
	}
	return csObj.Set("cadence", cad)
}

// heartbeat is cs.cadence.heartbeat(details): it records details, as JSON, as
// the progress of the activity the invocation runs. It fails outside a
// Cadence activity and when Cadence cannot be told, and fails with
// errActivityCanceled once the workflow requested the activity's
// cancellation, so that a function that does not catch it ends as canceled.
func (r *Runner) heartbeat(ctx context.Context, req domain.InvocationRequest, value goja.Value) error {
	if req.Trigger.Type != "cadence" {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "cadence heartbeat only for cadence trigger")
	}
	if len(req.CadenceTaskToken) == 0 {
		return cserrors.New(cserrors.CSCadenceHBFailed, "cadence heartbeat: the invocation has no task token")
	}
	if r.cadence == nil {
		return cserrors.New(cserrors.CSCadenceHBFailed, "cadence heartbeat: this invoker does not reach Cadence (cs_cadence_poller.cadence.addr)")
	}
	var details []byte
	if !goja.IsUndefined(value) && !goja.IsNull(value) {
		encoded, err := json.Marshal(value.Export())
		if err != nil {
			return cserrors.Wrap(cserrors.CSCadenceHBFailed, "cadence heartbeat: the details are not JSON", err)
		}
		details = encoded
	}
	cancelRequested, err := r.cadence.RecordActivityTaskHeartbeat(ctx, req.CadenceTaskToken, details)
	if err != nil {
		return cserrors.Wrap(cserrors.CSCadenceHBFailed, "failed to record cadence heartbeat", err)
	}
	if cancelRequested {
		return errActivityCanceled
	}
	return nil
}
