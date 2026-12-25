package hostservices

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// Workflows serves the calls of functions to the workflow API of Cadence
// (cs.cadence.startWorkflow and the calls beside it) from the frontend of the
// installation, for the tenant of each call, on the domains the
// configuration gives it (cs_cadence_poller.tenant_domains) and no other.
// Cadence knows no tenants: the manifest of a function names the domains it
// may use, the control plane checked them at publish, and this checks them
// again at every call, since an operator may take a domain from a tenant
// later.
type Workflows struct {
	cadence cadence.Workflows
	domains domain.CadenceDomains
}

var _ runtime.CadenceWorkflows = Workflows{}

// NewWorkflows returns the Workflows that serve the calls of the functions of
// each tenant on the domains domains gives it, through frontend.
func NewWorkflows(frontend cadence.Workflows, domains domain.CadenceDomains) Workflows {
	return Workflows{cadence: frontend, domains: domains}
}

// owns refuses a call of tenant to cadenceDomain unless the domain is one of
// the tenant's.
func (w Workflows) owns(tenant, cadenceDomain string) error {
	if strings.TrimSpace(tenant) == "" {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "a call to Cadence requires a tenant")
	}
	if !w.domains.Owns(tenant, cadenceDomain) {
		return cserrors.New(cserrors.CSRuntimeCapDenied,
			fmt.Sprintf("the Cadence domain %q is not one of the domains of tenant %s (cs_cadence_poller.tenant_domains)", cadenceDomain, tenant))
	}
	return nil
}

// StartWorkflow starts a run of a workflow of a domain of tenant.
func (w Workflows) StartWorkflow(ctx context.Context, tenant string, start domain.WorkflowStart) (domain.WorkflowRun, error) {
	if err := w.owns(tenant, start.Domain); err != nil {
		return domain.WorkflowRun{}, err
	}
	return w.cadence.StartWorkflow(ctx, start)
}

// SignalWorkflow sends a signal to a run of a workflow of a domain of
// tenant.
func (w Workflows) SignalWorkflow(ctx context.Context, tenant string, signal domain.WorkflowSignal) error {
	if err := w.owns(tenant, signal.Domain); err != nil {
		return err
	}
	return w.cadence.SignalWorkflow(ctx, signal)
}

// SignalWithStartWorkflow sends a signal to the open run of a workflow ID of
// a domain of tenant, which Cadence starts first when the ID has none.
func (w Workflows) SignalWithStartWorkflow(ctx context.Context, tenant string, start domain.WorkflowSignalWithStart) (domain.WorkflowRun, error) {
	if err := w.owns(tenant, start.Domain); err != nil {
		return domain.WorkflowRun{}, err
	}
	return w.cadence.SignalWithStartWorkflow(ctx, start)
}

// QueryWorkflow asks a run of a workflow of a domain of tenant a query.
func (w Workflows) QueryWorkflow(ctx context.Context, tenant string, query domain.WorkflowQuery) ([]byte, error) {
	if err := w.owns(tenant, query.Domain); err != nil {
		return nil, err
	}
	return w.cadence.QueryWorkflow(ctx, query)
}

// CancelWorkflow asks a run of a workflow of a domain of tenant to cancel
// itself.
func (w Workflows) CancelWorkflow(ctx context.Context, tenant string, cancel domain.WorkflowCancel) error {
	if err := w.owns(tenant, cancel.Domain); err != nil {
		return err
	}
	return w.cadence.CancelWorkflow(ctx, cancel)
}

// TerminateWorkflow ends a run of a workflow of a domain of tenant.
func (w Workflows) TerminateWorkflow(ctx context.Context, tenant string, terminate domain.WorkflowTerminate) error {
	if err := w.owns(tenant, terminate.Domain); err != nil {
		return err
	}
	return w.cadence.TerminateWorkflow(ctx, terminate)
}

// DescribeWorkflow says what Cadence knows of a run of a workflow of a
// domain of tenant.
func (w Workflows) DescribeWorkflow(ctx context.Context, tenant string, run domain.WorkflowRef) (domain.WorkflowDescription, error) {
	if err := w.owns(tenant, run.Domain); err != nil {
		return domain.WorkflowDescription{}, err
	}
	return w.cadence.DescribeWorkflow(ctx, run)
}

// WorkflowResult waits until a run of a workflow of a domain of tenant
// closes, wait at the most, and returns its result.
func (w Workflows) WorkflowResult(ctx context.Context, tenant string, run domain.WorkflowRef, wait time.Duration) ([]byte, error) {
	if err := w.owns(tenant, run.Domain); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	return w.cadence.WorkflowResult(ctx, run)
}
