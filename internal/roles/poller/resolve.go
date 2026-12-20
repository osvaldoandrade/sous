package poller

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// resolution is the function a task runs: its ref, pinned to a version, and
// that version's record.
type resolution struct {
	Ref     domain.Ref
	Version domain.Version
}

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
// It is the one place that resolves the version of a task.
func (p *poller) resolveActivity(ctx context.Context, binding domain.WorkerBinding, taskType string, live bool) (resolution, *resolveFailure) {
	ref, ok := binding.ActivityMap[taskType]
	if !ok {
		return resolution{}, &resolveFailure{reason: reasonNotMapped, detail: "activity not mapped"}
	}
	if live {
		if err := persistence.RequireLiveFunction(ctx, p.store, binding.Tenant, binding.Namespace, ref.Function); err != nil {
			return resolution{}, &resolveFailure{reason: reasonNotRunnable, detail: err.Error(), cause: err}
		}
	}
	version, err := p.store.ResolveVersion(ctx, binding.Tenant, binding.Namespace, ref.Function, ref.Alias, ref.Version)
	if err != nil {
		return resolution{}, &resolveFailure{reason: reasonResolveVersion, detail: err.Error(), cause: err}
	}
	meta, err := p.store.GetVersion(ctx, binding.Tenant, binding.Namespace, ref.Function, version)
	if err != nil {
		return resolution{}, &resolveFailure{reason: reasonNoVersion, detail: err.Error(), cause: err}
	}
	if !domain.IntersectsRoles(meta.Config.Authz.InvokeCadenceRoles, pollerPrincipal()) {
		return resolution{}, &resolveFailure{reason: reasonRoleMissing, detail: "invoke_cadence_roles missing"}
	}
	return resolution{Ref: domain.Ref{Function: ref.Function, Alias: ref.Alias, Version: version}, Version: meta}, nil
}
