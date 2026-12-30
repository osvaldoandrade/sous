package cadence

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Workflows is the workflow API of Cadence as a client of it sees it: it
// starts runs of workflows, signals, queries, cancels and terminates them,
// describes them and reads their results. Frontend is the worker's side of
// Cadence; this is the client's, which the calls of functions to Cadence use
// (cs.cadence.startWorkflow and the calls beside it). The gRPC client of
// internal/cadence/frontend implements it; tests use fakes.
//
// Cadence knows no tenants, and neither does Workflows: whoever serves a
// tenant through it checks that the domain of each call is the tenant's.
//
// A call fails with a *cserrors.CSError when Cadence refused it for a reason
// the caller can act on:
//
//   - CS_ALREADY_EXISTS: a start of a workflow ID that an open run holds, or
//     that the policy of reuse of the start refuses; the message names the
//     run.
//   - CS_NOT_FOUND: Cadence has no such domain, workflow or run, or the run
//     a signal, a cancellation or a termination names closed already.
//   - CS_VALIDATION_FAILED: Cadence refused the request as invalid, such as
//     a cron schedule it cannot read, a timeout it does not take, or a
//     search attribute its cluster has not registered or whose value is of
//     another type than the attribute's.
//   - CS_CADENCE_QUERY_FAILED: the workflow answered a query with a failure.
//   - CS_CADENCE_WORKFLOW_FAILED: the run whose result WorkflowResult waits
//     for closed without one.
//   - CS_RUNTIME_TIMEOUT: the run whose result WorkflowResult waits for is
//     still open when ctx ends.
//
// Any other failure, such as a frontend out of reach or too busy, carries no
// code: the caller gives it the code of its call.
type Workflows interface {
	// StartWorkflow starts a run of a workflow and returns it.
	StartWorkflow(ctx context.Context, start domain.WorkflowStart) (domain.WorkflowRun, error)
	// SignalWorkflow sends a signal to a run.
	SignalWorkflow(ctx context.Context, signal domain.WorkflowSignal) error
	// SignalWithStartWorkflow sends a signal to the open run of a workflow
	// ID, which it starts first when the ID has none, and returns the run
	// the signal went to.
	SignalWithStartWorkflow(ctx context.Context, start domain.WorkflowSignalWithStart) (domain.WorkflowRun, error)
	// QueryWorkflow asks a run a query and returns its answer, the bytes the
	// workflow answered; nil when it answered none.
	QueryWorkflow(ctx context.Context, query domain.WorkflowQuery) ([]byte, error)
	// CancelWorkflow asks a run to cancel itself. A run whose cancellation
	// was asked already is no failure.
	CancelWorkflow(ctx context.Context, cancel domain.WorkflowCancel) error
	// TerminateWorkflow ends a run at once.
	TerminateWorkflow(ctx context.Context, terminate domain.WorkflowTerminate) error
	// DescribeWorkflow says what Cadence knows of a run.
	DescribeWorkflow(ctx context.Context, run domain.WorkflowRef) (domain.WorkflowDescription, error)
	// WorkflowResult waits until the run closes, for as long as ctx lets
	// it, and returns its result, the bytes it completed with; nil when it
	// completed with none. A run that continued as new is followed to the
	// run it started.
	WorkflowResult(ctx context.Context, run domain.WorkflowRef) ([]byte, error)
}
