package frontend

import (
	"strings"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// otherRunEvent converts the events of the signals and cancel requests a
// workflow sends to other runs into out. It leaves out as it is for any
// other event.
func otherRunEvent(ev *apiv1.HistoryEvent, out *cadence.HistoryEvent) {
	switch a := ev.GetAttributes().(type) {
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

// external sets what the events of a signal or a cancel request name: the
// run it went to, the control of its decision, and the Initiated event of an
// outcome.
func external(out *cadence.HistoryEvent, domain string, run *apiv1.WorkflowExecution, ctrl []byte, initiated int64) {
	out.Domain, out.WorkflowID, out.RunID = domain, run.GetWorkflowId(), run.GetRunId()
	out.Control, out.InitiatedEventID = string(ctrl), initiated
}

// wireOtherRunDecision converts the decisions that signal another run or ask
// Cadence to cancel one. ok is false for any other decision.
func wireOtherRunDecision(d cadence.Decision) (wire *apiv1.Decision, ok bool) {
	switch {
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
		}}, true
	case d.Type == cadence.DecisionRequestCancelExternalWorkflowExecution && d.RequestCancelExternalWorkflowExecution != nil:
		c := d.RequestCancelExternalWorkflowExecution
		return &apiv1.Decision{Attributes: &apiv1.Decision_RequestCancelExternalWorkflowExecutionDecisionAttributes{
			RequestCancelExternalWorkflowExecutionDecisionAttributes: &apiv1.RequestCancelExternalWorkflowExecutionDecisionAttributes{
				Domain:            c.Domain,
				WorkflowExecution: &apiv1.WorkflowExecution{WorkflowId: c.WorkflowID, RunId: c.RunID},
				Control:           control(c.Control),
				ChildWorkflowOnly: c.ChildWorkflowOnly,
			},
		}}, true
	}
	return nil, false
}

// control is the control of a decision on the wire, or nothing when empty.
func control(c string) []byte {
	if c == "" {
		return nil
	}
	return []byte(c)
}
