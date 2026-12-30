package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// CadenceWorkflows starts and talks to the workflows of the Cadence domains of
// tenants, for the calls of functions to the workflow API of Cadence
// (cs.cadence.startWorkflow and the calls beside it). tenant is the tenant of
// the running invocation, supplied by the runtime. Cadence knows no tenants,
// so an implementation acts only on the domains of tenant and refuses any
// other with CS_RUNTIME_CAPABILITY_DENIED, whatever the manifest says: an
// operator may take a domain from a tenant after a version named it. It fails
// as cadence.Workflows does. The invoker serves the calls with
// internal/hostservices.Workflows; a process that runs a function reaches the
// invoker's through the worker.
type CadenceWorkflows interface {
	StartWorkflow(ctx context.Context, tenant string, start domain.WorkflowStart) (domain.WorkflowRun, error)
	SignalWorkflow(ctx context.Context, tenant string, signal domain.WorkflowSignal) error
	SignalWithStartWorkflow(ctx context.Context, tenant string, start domain.WorkflowSignalWithStart) (domain.WorkflowRun, error)
	// QueryWorkflow returns what the workflow answered; nil when it
	// answered nothing.
	QueryWorkflow(ctx context.Context, tenant string, query domain.WorkflowQuery) ([]byte, error)
	CancelWorkflow(ctx context.Context, tenant string, cancel domain.WorkflowCancel) error
	TerminateWorkflow(ctx context.Context, tenant string, terminate domain.WorkflowTerminate) error
	DescribeWorkflow(ctx context.Context, tenant string, run domain.WorkflowRef) (domain.WorkflowDescription, error)
	// WorkflowResult waits until the run closes, wait at the most, and
	// returns the result it completed with; nil when it completed with none.
	// The wait is an argument, and not the deadline of ctx, so that a
	// process that runs a function waits for the answer of its invoker
	// until the invocation ends, while the invoker ends the wait.
	WorkflowResult(ctx context.Context, tenant string, run domain.WorkflowRef, wait time.Duration) ([]byte, error)
}

// The names of the calls of the workflow API, as their errors name them.
const (
	callStartWorkflow           = "cs.cadence.startWorkflow"
	callSignalWorkflow          = "cs.cadence.signalWorkflow"
	callSignalWithStartWorkflow = "cs.cadence.signalWithStartWorkflow"
	callQueryWorkflow           = "cs.cadence.queryWorkflow"
	callCancelWorkflow          = "cs.cadence.cancelWorkflow"
	callTerminateWorkflow       = "cs.cadence.terminateWorkflow"
	callDescribeWorkflow        = "cs.cadence.describeWorkflow"
	callWorkflowResult          = "cs.cadence.workflowResult"
)

// WorkflowResultRequest is a call of cs.cadence.workflowResult as a runtime
// hands it to the host: the run, and how long to wait for it to close.
type WorkflowResultRequest struct {
	domain.WorkflowRef
	// TimeoutMS, when positive, is the longest the call waits.
	TimeoutMS int `json:"timeoutMs,omitempty"`
}

// The bounds of the wait of cs.cadence.workflowResult.
const (
	// WorkflowResultReserve is the time before the deadline of the
	// invocation at which a wait for the result of a run ends, so that the
	// function hears of a run still open and may answer.
	WorkflowResultReserve = 500 * time.Millisecond
	// minWorkflowResultWait is the least a wait gives Cadence to answer,
	// so that the result of a run that closed is read whatever time is
	// left.
	minWorkflowResultWait = 100 * time.Millisecond
)

// StartWorkflow starts a run of a workflow of a Cadence domain that the
// manifest lists under capabilities.cadence.domains, and returns it.
func (h *Host) StartWorkflow(ctx context.Context, start domain.WorkflowStart) (domain.WorkflowRun, error) {
	start = canonicalStart(start)
	if err := h.checkWorkflowCall(callStartWorkflow, start.Domain, start.Validate); err != nil {
		return domain.WorkflowRun{}, err
	}
	run, err := h.services.Workflows.StartWorkflow(ctx, h.request.Tenant, start)
	return run, callFailure(err, cserrors.CSCadenceUnavailable, callStartWorkflow)
}

// SignalWorkflow sends a signal to a run.
func (h *Host) SignalWorkflow(ctx context.Context, signal domain.WorkflowSignal) error {
	signal.Input = canonicalPayload(signal.Input)
	if err := h.checkWorkflowCall(callSignalWorkflow, signal.Domain, signal.Validate); err != nil {
		return err
	}
	return callFailure(h.services.Workflows.SignalWorkflow(ctx, h.request.Tenant, signal), cserrors.CSCadenceUnavailable, callSignalWorkflow)
}

// SignalWithStartWorkflow sends a signal to the open run of a workflow ID,
// which Cadence starts first when the ID has none, and returns the run the
// signal went to.
func (h *Host) SignalWithStartWorkflow(ctx context.Context, start domain.WorkflowSignalWithStart) (domain.WorkflowRun, error) {
	start.WorkflowStart = canonicalStart(start.WorkflowStart)
	start.SignalInput = canonicalPayload(start.SignalInput)
	if err := h.checkWorkflowCall(callSignalWithStartWorkflow, start.Domain, start.Validate); err != nil {
		return domain.WorkflowRun{}, err
	}
	run, err := h.services.Workflows.SignalWithStartWorkflow(ctx, h.request.Tenant, start)
	return run, callFailure(err, cserrors.CSCadenceUnavailable, callSignalWithStartWorkflow)
}

// QueryWorkflow asks a run a query and returns what the workflow answered,
// the bytes it answered; nil when it answered nothing.
func (h *Host) QueryWorkflow(ctx context.Context, query domain.WorkflowQuery) ([]byte, error) {
	query.Args = canonicalPayload(query.Args)
	if err := h.checkWorkflowCall(callQueryWorkflow, query.Domain, query.Validate); err != nil {
		return nil, err
	}
	answer, err := h.services.Workflows.QueryWorkflow(ctx, h.request.Tenant, query)
	return answer, callFailure(err, cserrors.CSCadenceUnavailable, callQueryWorkflow)
}

// CancelWorkflow asks a run to cancel itself. A run whose cancellation was
// asked already is no failure.
func (h *Host) CancelWorkflow(ctx context.Context, cancel domain.WorkflowCancel) error {
	if err := h.checkWorkflowCall(callCancelWorkflow, cancel.Domain, cancel.Validate); err != nil {
		return err
	}
	return callFailure(h.services.Workflows.CancelWorkflow(ctx, h.request.Tenant, cancel), cserrors.CSCadenceUnavailable, callCancelWorkflow)
}

// TerminateWorkflow ends a run at once.
func (h *Host) TerminateWorkflow(ctx context.Context, terminate domain.WorkflowTerminate) error {
	terminate.Details = canonicalPayload(terminate.Details)
	if err := h.checkWorkflowCall(callTerminateWorkflow, terminate.Domain, terminate.Validate); err != nil {
		return err
	}
	return callFailure(h.services.Workflows.TerminateWorkflow(ctx, h.request.Tenant, terminate), cserrors.CSCadenceUnavailable, callTerminateWorkflow)
}

// DescribeWorkflow says what Cadence knows of a run.
func (h *Host) DescribeWorkflow(ctx context.Context, run domain.WorkflowRef) (domain.WorkflowDescription, error) {
	if err := h.checkWorkflowCall(callDescribeWorkflow, run.Domain, run.Validate); err != nil {
		return domain.WorkflowDescription{}, err
	}
	d, err := h.services.Workflows.DescribeWorkflow(ctx, h.request.Tenant, run)
	return d, callFailure(err, cserrors.CSCadenceUnavailable, callDescribeWorkflow)
}

// WorkflowResult waits until a run closes and returns the result it
// completed with; nil when it completed with none. It waits for timeoutMs
// when the request gives it, and never past WorkflowResultReserve before the
// deadline of the invocation, nor less than a tenth of a second. A run still
// open when the wait ends fails it with CS_RUNTIME_TIMEOUT, and one that
// closed without a result with CS_CADENCE_WORKFLOW_FAILED.
func (h *Host) WorkflowResult(ctx context.Context, req WorkflowResultRequest) ([]byte, error) {
	validate := func() error {
		if req.TimeoutMS < 0 {
			return cserrors.New(cserrors.CSValidationFailed, "timeoutMs must not be negative")
		}
		return req.Validate()
	}
	if err := h.checkWorkflowCall(callWorkflowResult, req.Domain, validate); err != nil {
		return nil, err
	}
	result, err := h.services.Workflows.WorkflowResult(ctx, h.request.Tenant, req.WorkflowRef, h.resultWait(ctx, req.TimeoutMS))
	return result, callFailure(err, cserrors.CSCadenceUnavailable, callWorkflowResult)
}

// maxWorkflowResultWait bounds a wait that has no deadline to keep to: the
// longest a function may run.
const maxWorkflowResultWait = 15 * time.Minute

// resultWait is how long cs.cadence.workflowResult waits for a run to close:
// until WorkflowResultReserve before the deadline of the invocation, the
// earlier of the one of the request and the one of ctx, or timeoutMS when
// that is shorter, and minWorkflowResultWait at least.
func (h *Host) resultWait(ctx context.Context, timeoutMS int) time.Duration {
	var deadline time.Time
	if h.request.DeadlineMS > 0 {
		deadline = time.UnixMilli(h.request.DeadlineMS)
	}
	if d, ok := ctx.Deadline(); ok && (deadline.IsZero() || d.Before(deadline)) {
		deadline = d
	}
	wait := maxWorkflowResultWait
	if !deadline.IsZero() {
		wait = time.Until(deadline) - WorkflowResultReserve
	}
	if limit := time.Duration(timeoutMS) * time.Millisecond; timeoutMS > 0 && limit < wait {
		wait = limit
	}
	return max(wait, minWorkflowResultWait)
}

// checkWorkflowCall checks a call of the workflow API before it is made: its
// arguments (validate), its domain against the manifest, and that the
// runtime reaches Cadence. The domain is checked against the tenant by
// whoever serves the call (CadenceWorkflows).
func (h *Host) checkWorkflowCall(call, cadenceDomain string, validate func() error) error {
	if err := validate(); err != nil {
		return namedFailure(call, err)
	}
	if err := CadenceDomainCheck(h.caps.Cadence)(call, cadenceDomain); err != nil {
		return err
	}
	if h.services.Workflows == nil {
		return cserrors.New(cserrors.CSCadenceUnavailable, call+": this runtime does not reach Cadence (cs_cadence_poller.cadence.addr)")
	}
	return nil
}

// namedFailure is err, a failure with a code of the platform, with its
// message after the name of the call.
func namedFailure(call string, err error) error {
	var coded *cserrors.CSError
	if !errors.As(err, &coded) {
		return err
	}
	named := *coded
	named.Message = call + ": " + coded.Message
	return &named
}

// canonicalStart is start with its input and the values of its memo and of
// its search attributes as Cadence gets them from every runtime
// (canonicalPayload). A memo field or a search attribute of null keeps it.
func canonicalStart(start domain.WorkflowStart) domain.WorkflowStart {
	start.Input = canonicalPayload(start.Input)
	start.Memo = canonicalFields(start.Memo)
	start.SearchAttributes = canonicalFields(start.SearchAttributes)
	return start
}

// canonicalFields are fields, values by name of a start, each as
// canonicalPayload makes it, but that one of null stays as it was written.
func canonicalFields(fields map[string]json.RawMessage) map[string]json.RawMessage {
	if len(fields) == 0 {
		return fields
	}
	canonical := make(map[string]json.RawMessage, len(fields))
	for name, value := range fields {
		if canonical[name] = canonicalPayload(value); canonical[name] == nil {
			canonical[name] = value
		}
	}
	return canonical
}

// canonicalPayload is raw, a payload of a call of the workflow API, as
// Cadence gets it whatever the runtime of the function: compact JSON with the
// keys of its objects in order and its numbers as they were written, as a
// value of cs.kv is stored; none for no bytes and for the JSON null, which a
// function that leaves a payload out sends in a runtime without undefined.
// Bytes that are not one JSON value stay as they are, for the call to refuse
// them.
func canonicalPayload(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if !json.Valid(trimmed) {
		return raw
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return raw
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return raw
	}
	return canonical
}
