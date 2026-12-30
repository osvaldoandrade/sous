package frontend

import (
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// otherRunEvent converts the events of child workflows, and of the signals
// and cancel requests a workflow sends to other runs, into out. It leaves out
// as it is for any other event.
func otherRunEvent(ev *apiv1.HistoryEvent, out *cadence.HistoryEvent) {
	switch a := ev.GetAttributes().(type) {
	case *apiv1.HistoryEvent_StartChildWorkflowExecutionInitiatedEventAttributes:
		attrs := a.StartChildWorkflowExecutionInitiatedEventAttributes
		out.Domain, out.WorkflowID, out.WorkflowType = attrs.GetDomain(), attrs.GetWorkflowId(), attrs.GetWorkflowType().GetName()
		out.Control = string(attrs.GetControl())
	case *apiv1.HistoryEvent_StartChildWorkflowExecutionFailedEventAttributes:
		attrs := a.StartChildWorkflowExecutionFailedEventAttributes
		out.Domain, out.WorkflowID, out.WorkflowType = attrs.GetDomain(), attrs.GetWorkflowId(), attrs.GetWorkflowType().GetName()
		out.Control, out.InitiatedEventID = string(attrs.GetControl()), attrs.GetInitiatedEventId()
		out.Reason = strings.TrimPrefix(attrs.GetCause().String(), "CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_")
	case *apiv1.HistoryEvent_ChildWorkflowExecutionStartedEventAttributes:
		attrs := a.ChildWorkflowExecutionStartedEventAttributes
		child(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetWorkflowType(), attrs.GetInitiatedEventId())
	case *apiv1.HistoryEvent_ChildWorkflowExecutionCompletedEventAttributes:
		attrs := a.ChildWorkflowExecutionCompletedEventAttributes
		child(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetWorkflowType(), attrs.GetInitiatedEventId())
		out.Payload = attrs.GetResult().GetData()
	case *apiv1.HistoryEvent_ChildWorkflowExecutionFailedEventAttributes:
		attrs := a.ChildWorkflowExecutionFailedEventAttributes
		child(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetWorkflowType(), attrs.GetInitiatedEventId())
		out.Reason, out.Payload = attrs.GetFailure().GetReason(), attrs.GetFailure().GetDetails()
	case *apiv1.HistoryEvent_ChildWorkflowExecutionCanceledEventAttributes:
		attrs := a.ChildWorkflowExecutionCanceledEventAttributes
		child(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetWorkflowType(), attrs.GetInitiatedEventId())
		out.Payload = attrs.GetDetails().GetData()
	case *apiv1.HistoryEvent_ChildWorkflowExecutionTimedOutEventAttributes:
		attrs := a.ChildWorkflowExecutionTimedOutEventAttributes
		child(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetWorkflowType(), attrs.GetInitiatedEventId())
		out.Reason = strings.TrimPrefix(attrs.GetTimeoutType().String(), "TIMEOUT_TYPE_")
	case *apiv1.HistoryEvent_ChildWorkflowExecutionTerminatedEventAttributes:
		attrs := a.ChildWorkflowExecutionTerminatedEventAttributes
		child(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetWorkflowType(), attrs.GetInitiatedEventId())
	case *apiv1.HistoryEvent_SignalExternalWorkflowExecutionInitiatedEventAttributes:
		attrs := a.SignalExternalWorkflowExecutionInitiatedEventAttributes
		external(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetControl(), 0)
		out.SignalName = attrs.GetSignalName()
	case *apiv1.HistoryEvent_SignalExternalWorkflowExecutionFailedEventAttributes:
		attrs := a.SignalExternalWorkflowExecutionFailedEventAttributes
		external(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetControl(), attrs.GetInitiatedEventId())
		out.Reason = strings.TrimPrefix(attrs.GetCause().String(), "SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_")
	case *apiv1.HistoryEvent_ExternalWorkflowExecutionSignaledEventAttributes:
		attrs := a.ExternalWorkflowExecutionSignaledEventAttributes
		external(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetControl(), attrs.GetInitiatedEventId())
	case *apiv1.HistoryEvent_RequestCancelExternalWorkflowExecutionInitiatedEventAttributes:
		attrs := a.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes
		external(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetControl(), 0)
	case *apiv1.HistoryEvent_RequestCancelExternalWorkflowExecutionFailedEventAttributes:
		attrs := a.RequestCancelExternalWorkflowExecutionFailedEventAttributes
		external(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), attrs.GetControl(), attrs.GetInitiatedEventId())
		out.Reason = strings.TrimPrefix(attrs.GetCause().String(), "CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_")
	case *apiv1.HistoryEvent_ExternalWorkflowExecutionCancelRequestedEventAttributes:
		attrs := a.ExternalWorkflowExecutionCancelRequestedEventAttributes
		external(out, attrs.GetDomain(), attrs.GetWorkflowExecution(), nil, attrs.GetInitiatedEventId())
	}
}

// child sets what the events of a child after its start name: the child and
// the Initiated event of its start.
func child(out *cadence.HistoryEvent, domain string, run *apiv1.WorkflowExecution, workflowType *apiv1.WorkflowType, initiated int64) {
	out.Domain, out.WorkflowID, out.RunID = domain, run.GetWorkflowId(), run.GetRunId()
	out.WorkflowType, out.InitiatedEventID = workflowType.GetName(), initiated
}

// external sets what the events of a signal or a cancel request name: the
// run it went to, the control of its decision, and the Initiated event of an
// outcome.
func external(out *cadence.HistoryEvent, domain string, run *apiv1.WorkflowExecution, ctrl []byte, initiated int64) {
	out.Domain, out.WorkflowID, out.RunID = domain, run.GetWorkflowId(), run.GetRunId()
	out.Control, out.InitiatedEventID = string(ctrl), initiated
}

// wireOtherRunDecision converts the decisions that start a child workflow,
// signal another run, ask Cadence to cancel one, or continue the run as new.
// ok is false for any other decision.
func wireOtherRunDecision(d cadence.Decision) (wire *apiv1.Decision, ok bool, err error) {
	switch {
	case d.Type == cadence.DecisionStartChildWorkflowExecution && d.StartChildWorkflowExecution != nil:
		attrs, err := startChildWorkflow(d.StartChildWorkflowExecution)
		if err != nil {
			return nil, true, err
		}
		return &apiv1.Decision{Attributes: &apiv1.Decision_StartChildWorkflowExecutionDecisionAttributes{
			StartChildWorkflowExecutionDecisionAttributes: attrs,
		}}, true, nil
	case d.Type == cadence.DecisionSignalExternalWorkflowExecution && d.SignalExternalWorkflowExecution != nil:
		s := d.SignalExternalWorkflowExecution
		return &apiv1.Decision{Attributes: &apiv1.Decision_SignalExternalWorkflowExecutionDecisionAttributes{
			SignalExternalWorkflowExecutionDecisionAttributes: &apiv1.SignalExternalWorkflowExecutionDecisionAttributes{
				Domain:            s.Domain,
				WorkflowExecution: &apiv1.WorkflowExecution{WorkflowId: s.WorkflowID, RunId: s.RunID},
				SignalName:        s.SignalName,
				Input:             payload(s.Input),
				Control:           control(s.Control),
				ChildWorkflowOnly: s.ChildWorkflowOnly,
			},
		}}, true, nil
	case d.Type == cadence.DecisionRequestCancelExternalWorkflowExecution && d.RequestCancelExternalWorkflowExecution != nil:
		c := d.RequestCancelExternalWorkflowExecution
		return &apiv1.Decision{Attributes: &apiv1.Decision_RequestCancelExternalWorkflowExecutionDecisionAttributes{
			RequestCancelExternalWorkflowExecutionDecisionAttributes: &apiv1.RequestCancelExternalWorkflowExecutionDecisionAttributes{
				Domain:            c.Domain,
				WorkflowExecution: &apiv1.WorkflowExecution{WorkflowId: c.WorkflowID, RunId: c.RunID},
				Control:           control(c.Control),
				ChildWorkflowOnly: c.ChildWorkflowOnly,
			},
		}}, true, nil
	case d.Type == cadence.DecisionContinueAsNewWorkflowExecution && d.ContinueAsNewWorkflowExecution != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_ContinueAsNewWorkflowExecutionDecisionAttributes{
			ContinueAsNewWorkflowExecutionDecisionAttributes: continueAsNew(d.ContinueAsNewWorkflowExecution),
		}}, true, nil
	}
	return nil, false, nil
}

// parentClosePolicies and workflowIDReusePolicies are the policies on the
// wire. The empty policy is left out, and Cadence applies its default.
var (
	parentClosePolicies = map[cadence.ParentClosePolicy]apiv1.ParentClosePolicy{
		"":                               apiv1.ParentClosePolicy_PARENT_CLOSE_POLICY_INVALID,
		cadence.ParentCloseTerminate:     apiv1.ParentClosePolicy_PARENT_CLOSE_POLICY_TERMINATE,
		cadence.ParentCloseRequestCancel: apiv1.ParentClosePolicy_PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		cadence.ParentCloseAbandon:       apiv1.ParentClosePolicy_PARENT_CLOSE_POLICY_ABANDON,
	}
	workflowIDReusePolicies = map[cadence.WorkflowIDReusePolicy]apiv1.WorkflowIdReusePolicy{
		"": apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_INVALID,
		cadence.WorkflowIDReuseAllowDuplicateFailedOnly: apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		cadence.WorkflowIDReuseAllowDuplicate:           apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		cadence.WorkflowIDReuseRejectDuplicate:          apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		cadence.WorkflowIDReuseTerminateIfRunning:       apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,
	}
)

// startChildWorkflow converts the attributes of a StartChildWorkflowExecution
// decision. A policy the wire does not have is an error.
func startChildWorkflow(s *cadence.StartChildWorkflowDecision) (*apiv1.StartChildWorkflowExecutionDecisionAttributes, error) {
	closePolicy, ok := parentClosePolicies[s.ParentClosePolicy]
	if !ok {
		return nil, fmt.Errorf("unknown parent close policy %q", s.ParentClosePolicy)
	}
	reusePolicy, ok := workflowIDReusePolicies[s.WorkflowIDReusePolicy]
	if !ok {
		return nil, fmt.Errorf("unknown workflow ID reuse policy %q", s.WorkflowIDReusePolicy)
	}
	return &apiv1.StartChildWorkflowExecutionDecisionAttributes{
		Domain:                       s.Domain,
		WorkflowId:                   s.WorkflowID,
		WorkflowType:                 &apiv1.WorkflowType{Name: s.WorkflowType},
		TaskList:                     optionalTaskList(s.Tasklist),
		Input:                        payload(s.Input),
		ExecutionStartToCloseTimeout: duration(s.ExecutionStartToCloseTimeout),
		TaskStartToCloseTimeout:      duration(s.TaskStartToCloseTimeout),
		ParentClosePolicy:            closePolicy,
		Control:                      control(s.Control),
		WorkflowIdReusePolicy:        reusePolicy,
		RetryPolicy:                  retryPolicy(s.RetryPolicy),
		CronSchedule:                 s.CronSchedule,
		SearchAttributes:             searchAttributes(s.SearchAttributes),
	}, nil
}

// continueAsNew converts the attributes of a ContinueAsNewWorkflowExecution
// decision. What is empty is left out, and Cadence takes it from the run
// that closes, but for the search attributes: the new run has none unless
// the decision names them.
func continueAsNew(c *cadence.ContinueAsNewWorkflowDecision) *apiv1.ContinueAsNewWorkflowExecutionDecisionAttributes {
	attrs := &apiv1.ContinueAsNewWorkflowExecutionDecisionAttributes{
		TaskList:                     optionalTaskList(c.Tasklist),
		Input:                        payload(c.Input),
		ExecutionStartToCloseTimeout: duration(c.ExecutionStartToCloseTimeout),
		TaskStartToCloseTimeout:      duration(c.TaskStartToCloseTimeout),
		SearchAttributes:             searchAttributes(c.SearchAttributes),
	}
	if c.WorkflowType != "" {
		attrs.WorkflowType = &apiv1.WorkflowType{Name: c.WorkflowType}
	}
	return attrs
}

// control is the control of a decision on the wire, or nothing when empty.
func control(c string) []byte {
	if c == "" {
		return nil
	}
	return []byte(c)
}
