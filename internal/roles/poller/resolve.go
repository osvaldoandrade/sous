package poller

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// resolveFailure is why the function of a task could not be resolved: the
// reason and detail an activity is failed with, and the error behind them.
type resolveFailure struct {
	reason string
	detail string
	cause  error
}

func (f *resolveFailure) Error() string { return f.reason + ": " + f.detail }

func (f *resolveFailure) Unwrap() error { return f.cause }

// Why the function of a task could not be resolved, as Cadence is told.
const (
	reasonNotMapped      = "mapping_not_found"
	reasonNotRunnable    = "function_not_runnable"
	reasonResolveVersion = "resolve_version_failed"
	reasonNoVersion      = "version_not_found"
	reasonRoleMissing    = "role_missing"
)

// resolveActivity resolves the function a binding maps a task type to (an
// activity type, or the workflow type of a workflow-kind binding): the
// version its alias or version names, and that version's record, which must
// allow the poller's principal among its cadence roles. With live set, the
// function must also not be deleted; the invoker checks that itself for the
// activities it runs.
//
// It resolves with the resolver of the invocations (internal/app/invocation),
// as the gateway and the control plane do, and reads what it read before:
// the function when live is set, then the alias and the version.
func (p *poller) resolveActivity(ctx context.Context, binding domain.WorkerBinding, taskType string, live bool) (invocation.Target, *resolveFailure) {
	ref, ok := binding.ActivityMap[taskType]
	if !ok {
		return invocation.Target{}, &resolveFailure{reason: reasonNotMapped, detail: "activity not mapped"}
	}
	resolver := invocation.NewResolver(p.store, nil)
	if live {
		if err := resolver.Live(ctx, binding.Tenant, binding.Namespace, ref.Function); err != nil {
			return invocation.Target{}, &resolveFailure{reason: reasonNotRunnable, detail: err.Error(), cause: err}
		}
	}
	target, err := resolver.Version(ctx, binding.Tenant, binding.Namespace, ref)
	if err != nil {
		return invocation.Target{}, &resolveFailure{reason: versionFailure(err), detail: err.Error(), cause: err}
	}
	if !domain.IntersectsRoles(target.Version.Config.Authz.InvokeCadenceRoles, pollerPrincipal()) {
		return invocation.Target{}, &resolveFailure{reason: reasonRoleMissing, detail: "invoke_cadence_roles missing"}
	}
	return target, nil
}

// versionFailure is the reason Cadence is told when the version of a task
// could not be resolved: the record of the version could not be read, or
// before that its alias or number could not be resolved.
func versionFailure(err error) string {
	if invocation.FailedStep(err) == invocation.StepVersion {
		return reasonNoVersion
	}
	return reasonResolveVersion
}
