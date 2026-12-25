// Package cadencefake is a stand-in, for tests, of what serves the calls of
// functions to the workflow API of Cadence (runtime.CadenceWorkflows): it
// keeps each call it is given, with the tenant and the request, and answers
// with what the test set.
package cadencefake

import (
	"context"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Call is a call the fake was given: the name of its method, the tenant and
// the request; for WorkflowResult, the wait it was given.
type Call struct {
	Op      string
	Tenant  string
	Request any
	Wait    time.Duration
}

// Workflows answers every call with the fields of the same name, or fails
// it with Err, or with the error of Errs that its method names. It is safe
// for concurrent use.
type Workflows struct {
	Run         domain.WorkflowRun
	Answer      []byte
	Description domain.WorkflowDescription
	Result      []byte
	Err         error
	Errs        map[string]error

	mu    sync.Mutex
	calls []Call
}

// Calls returns the calls the fake was given, in order.
func (w *Workflows) Calls() []Call {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]Call(nil), w.calls...)
}

func (w *Workflows) record(op, tenant string, req any, wait time.Duration) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, Call{Op: op, Tenant: tenant, Request: req, Wait: wait})
	if err, ok := w.Errs[op]; ok {
		return err
	}
	return w.Err
}

// StartWorkflow records the start and answers Run.
func (w *Workflows) StartWorkflow(_ context.Context, tenant string, start domain.WorkflowStart) (domain.WorkflowRun, error) {
	if err := w.record("StartWorkflow", tenant, start, 0); err != nil {
		return domain.WorkflowRun{}, err
	}
	return w.Run, nil
}

// SignalWorkflow records the signal.
func (w *Workflows) SignalWorkflow(_ context.Context, tenant string, signal domain.WorkflowSignal) error {
	return w.record("SignalWorkflow", tenant, signal, 0)
}

// SignalWithStartWorkflow records the signal and answers Run.
func (w *Workflows) SignalWithStartWorkflow(_ context.Context, tenant string, start domain.WorkflowSignalWithStart) (domain.WorkflowRun, error) {
	if err := w.record("SignalWithStartWorkflow", tenant, start, 0); err != nil {
		return domain.WorkflowRun{}, err
	}
	return w.Run, nil
}

// QueryWorkflow records the query and answers Answer.
func (w *Workflows) QueryWorkflow(_ context.Context, tenant string, query domain.WorkflowQuery) ([]byte, error) {
	if err := w.record("QueryWorkflow", tenant, query, 0); err != nil {
		return nil, err
	}
	return w.Answer, nil
}

// CancelWorkflow records the cancellation.
func (w *Workflows) CancelWorkflow(_ context.Context, tenant string, cancel domain.WorkflowCancel) error {
	return w.record("CancelWorkflow", tenant, cancel, 0)
}

// TerminateWorkflow records the termination.
func (w *Workflows) TerminateWorkflow(_ context.Context, tenant string, terminate domain.WorkflowTerminate) error {
	return w.record("TerminateWorkflow", tenant, terminate, 0)
}

// DescribeWorkflow records the run and answers Description.
func (w *Workflows) DescribeWorkflow(_ context.Context, tenant string, run domain.WorkflowRef) (domain.WorkflowDescription, error) {
	if err := w.record("DescribeWorkflow", tenant, run, 0); err != nil {
		return domain.WorkflowDescription{}, err
	}
	return w.Description, nil
}

// WorkflowResult records the run and the wait, and answers Result.
func (w *Workflows) WorkflowResult(_ context.Context, tenant string, run domain.WorkflowRef, wait time.Duration) ([]byte, error) {
	if err := w.record("WorkflowResult", tenant, run, wait); err != nil {
		return nil, err
	}
	return w.Result, nil
}
