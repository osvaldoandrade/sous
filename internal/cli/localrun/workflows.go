package localrun

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// offlineWorkflows refuses the calls of the workflow API of Cadence of an
// offline run, each with an error that says why.
type offlineWorkflows struct{}

func (offlineWorkflows) StartWorkflow(context.Context, string, domain.WorkflowStart) (domain.WorkflowRun, error) {
	return domain.WorkflowRun{}, offline("cs.cadence.startWorkflow")
}

func (offlineWorkflows) SignalWorkflow(context.Context, string, domain.WorkflowSignal) error {
	return offline("cs.cadence.signalWorkflow")
}

func (offlineWorkflows) SignalWithStartWorkflow(context.Context, string, domain.WorkflowSignalWithStart) (domain.WorkflowRun, error) {
	return domain.WorkflowRun{}, offline("cs.cadence.signalWithStartWorkflow")
}

func (offlineWorkflows) QueryWorkflow(context.Context, string, domain.WorkflowQuery) ([]byte, error) {
	return nil, offline("cs.cadence.queryWorkflow")
}

func (offlineWorkflows) CancelWorkflow(context.Context, string, domain.WorkflowCancel) error {
	return offline("cs.cadence.cancelWorkflow")
}

func (offlineWorkflows) TerminateWorkflow(context.Context, string, domain.WorkflowTerminate) error {
	return offline("cs.cadence.terminateWorkflow")
}

func (offlineWorkflows) DescribeWorkflow(context.Context, string, domain.WorkflowRef) (domain.WorkflowDescription, error) {
	return domain.WorkflowDescription{}, offline("cs.cadence.describeWorkflow")
}

func (offlineWorkflows) WorkflowResult(context.Context, string, domain.WorkflowRef, time.Duration) ([]byte, error) {
	return nil, offline("cs.cadence.workflowResult")
}
