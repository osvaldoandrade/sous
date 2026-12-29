package poller

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/workflow"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// A local activity is an activity of a workflow that the poller runs itself,
// in the decision task in which the workflow asks for it
// (cs.workflow.executeLocalActivity): Cadence hands out no activity task. The
// poller invokes the function a scheduleActivity with the same activity type
// and task list would run, and the workflow executor records the outcome in
// the history, in a marker of the decision task.

const (
	// defaultDecisionTimeout is the time a decision task has when the history
	// of its run names none: Cadence's default.
	defaultDecisionTimeout = 10 * time.Second
	// maxAnswerMargin bounds the part of a decision task's time that is kept
	// to answer Cadence, in which no local activity runs: a fifth of the
	// time, at most this.
	maxAnswerMargin = 2 * time.Second
	// reasonStartToClose is the reason a local activity times out with, the
	// one Cadence gives an activity that ran past its start-to-close timeout.
	reasonStartToClose = "START_TO_CLOSE"
)

// executor is what runs the workflow of a decision or query task of binding
// that the poller took at received. A workflow may name a domain other than
// its run's only when the binding's tenant owns it, and its local activities
// run by the activity bindings of that tenant.
func (p *poller) executor(binding domain.WorkerBinding, task *cadence.DecisionTask, received time.Time) *workflow.Executor {
	return &workflow.Executor{OtherDomain: p.ownedBy(binding.Tenant), LocalActivity: p.localActivities(binding, task, received)}
}

// localActivities returns what runs the local activities of the workflow of
// task, a decision task of binding that the poller took at received.
//
// A local activity ends within its decision task, whose time counts from
// received: its function must end a margin before the task's timeout
// (endBy), and the poller waits for the outcome half that margin longer
// (answerBy), which leaves the other half to answer Cadence.
func (p *poller) localActivities(binding domain.WorkerBinding, task *cadence.DecisionTask, received time.Time) workflow.LocalActivityFunc {
	timeout := decisionTimeout(task)
	margin := min(timeout/5, maxAnswerMargin)
	run := localRun{
		binding: binding, task: task,
		endBy: received.Add(timeout - margin), answerBy: received.Add(timeout - margin/2),
	}
	return func(ctx context.Context, req workflow.LocalActivityRequest) workflow.LocalActivityOutcome {
		return p.runLocalActivity(ctx, run, req)
	}
}

// localRun is what the local activities of one decision task share: the
// workflow binding and the task, and the times the task leaves them.
type localRun struct {
	binding domain.WorkerBinding
	task    *cadence.DecisionTask
	// endBy is when the function of a local activity must have ended, and
	// answerBy when the poller stops waiting for its outcome.
	endBy, answerBy time.Time
}

// decisionTimeout is the time each decision task of the run of task has: the
// timeout the run started with, as its WorkflowExecutionStarted event has it.
func decisionTimeout(task *cadence.DecisionTask) time.Duration {
	for _, ev := range task.History {
		if ev.Type == cadence.EventWorkflowExecutionStarted && ev.TaskStartToCloseTimeout > 0 {
			return ev.TaskStartToCloseTimeout
		}
	}
	return defaultDecisionTimeout
}

// runLocalActivity runs one local activity to its outcome. Its function is
// the one the activity binding of its task list maps its activity type to,
// invoked as the function of an activity task is. A function that cannot be
// resolved fails the local activity with the reason an activity task is
// failed with; one that does not end in the time the local activity has
// times it out.
func (p *poller) runLocalActivity(ctx context.Context, run localRun, req workflow.LocalActivityRequest) workflow.LocalActivityOutcome {
	tasklist := cmp.Or(req.Tasklist, run.binding.Tasklist)
	binding, ok := p.activityBinding(run.binding.Tenant, run.task.Domain, tasklist, req.ActivityType)
	if !ok {
		return localFailure(reasonNotMapped, fmt.Appendf(nil, "no activity binding of the task list %q of the domain %q", tasklist, run.task.Domain))
	}
	resolved, failure := p.resolveActivity(ctx, binding, req.ActivityType)
	if failure != nil {
		return localFailure(failure.reason, []byte(failure.detail))
	}
	now := p.now()
	deadline := minTime(resolved.Deadline(now), run.endBy)
	if req.StartToCloseTimeout > 0 {
		deadline = minTime(deadline, now.Add(req.StartToCloseTimeout))
	}
	if !deadline.After(now) || ctx.Err() != nil {
		return localTimeout()
	}
	inv := p.localActivityInvocation(binding, run.task, req, resolved, deadline)
	// The invocation is not given up with the decision task: its activation
	// is recorded, and a decision task that Cadence tries again continues
	// it, as a task of an activity delivered again does.
	invokeCtx := invocation.WithTarget(context.WithoutCancel(ctx), resolved)
	ended := make(chan domain.InvocationResult, 1)
	p.work.Go(func() { ended <- p.invoke(invokeCtx, inv) })
	wait := time.NewTimer(run.answerBy.Sub(now))
	defer wait.Stop()
	select {
	case res := <-ended:
		return p.localOutcome(ctx, binding.OutputCodec, res)
	case <-wait.C:
		p.logger.Warn(ctx, "the local activity "+req.ID+" of run "+run.task.RunID+" (activation "+inv.ActivationID+") did not end with its decision task")
		return localTimeout()
	case <-ctx.Done():
		// Nobody waits for the outcome any more.
		return localTimeout()
	}
}

// activityBinding finds the binding that runs the activities of activityType
// of a task list of a domain for a tenant, among the bindings the poller
// polls: an activity binding on that domain and task list. When several are,
// the first by its key that maps the type is the one; when none maps it, any
// of them is, whose map then fails the resolution.
func (p *poller) activityBinding(tenant, cadenceDomain, tasklist, activityType string) (domain.WorkerBinding, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var unmapped *domain.WorkerBinding
	for _, key := range slices.Sorted(maps.Keys(p.running)) {
		b := p.running[key].binding
		if b.Kind == domain.CadenceBindingKindWorkflow || b.Tenant != tenant || b.Domain != cadenceDomain || b.Tasklist != tasklist {
			continue
		}
		if _, mapped := b.ActivityMap[activityType]; mapped {
			return b, true
		}
		if unmapped == nil {
			unmapped = &b
		}
	}
	if unmapped != nil {
		return *unmapped, true
	}
	return domain.WorkerBinding{}, false
}

// localActivityInvocation is the invocation that runs the function of a local
// activity: that of an activity task (activityInvocation) which Cadence did
// not hand out, so without a task token, and whose source says that the
// activity is local. The function must end by deadline.
func (p *poller) localActivityInvocation(binding domain.WorkerBinding, task *cadence.DecisionTask, req workflow.LocalActivityRequest, resolved invocation.Target, deadline time.Time) domain.InvocationRequest {
	activity := &cadence.ActivityTask{
		Local:  true,
		Domain: task.Domain, Tasklist: binding.Tasklist, WorkflowID: task.WorkflowID, RunID: task.RunID, WorkflowType: task.WorkflowType,
		ActivityID: req.ID, ActivityType: req.ActivityType, Input: req.Input,
	}
	inv := p.activityInvocation(binding, activity, resolved, localActivationID(binding.Tenant, binding.Tasklist, task, req))
	inv.DeadlineMS = deadline.UnixMilli()
	return inv
}

// localActivationID derives the activation ID of a local activity from its
// run, its name in the run and what the workflow asked for, as activationIDOf
// derives an activity's from its task token. A decision task that Cadence
// tries again asks for the same local activities, so each continues its
// activation, and the invoker answers one that finished from its record
// instead of running the function again. The activity type, the task list
// and the input are part of the name so that a record never answers another
// call: one a new version of the workflow makes under the same name, after a
// decision task that failed.
func localActivationID(tenant, tasklist string, task *cadence.DecisionTask, req workflow.LocalActivityRequest) string {
	input := sha256.Sum256(req.Input)
	name := strings.Join([]string{"cadence-local", tenant, task.Domain, task.RunID, req.ID, tasklist, req.ActivityType, hex.EncodeToString(input[:])}, "\x00")
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(name)).String()
}

// localOutcome is the outcome of a local activity whose invocation ended with
// res: what an activity task is answered with (completeActivity), so that a
// workflow gets the same result and the same failure from both. The result is
// the function's response in the binding's output codec; a function that
// failed fails the local activity with the reason and the invocation's error
// as details; one stopped at its deadline times it out.
func (p *poller) localOutcome(ctx context.Context, outputCodec string, res domain.InvocationResult) workflow.LocalActivityOutcome {
	switch res.Status {
	case "success":
		payload, err := encodeActivityPayload(outputCodec, res.Result)
		if err != nil {
			p.logger.Warn(ctx, "codec encode failed: "+err.Error())
			return localFailure(reasonCodecEncode, []byte(err.Error()))
		}
		return workflow.LocalActivityOutcome{Result: payload}
	case "timeout":
		return localTimeout()
	default:
		return localFailure(failureReason(res.Status), encodeFailure(res.Error))
	}
}

// localFailure is the outcome of a local activity that failed.
func localFailure(reason string, details []byte) workflow.LocalActivityOutcome {
	return workflow.LocalActivityOutcome{Kind: workflow.LocalActivityFailed, Reason: reason, Details: details}
}

// localTimeout is the outcome of a local activity that did not end in its
// time. It is the same whoever saw the time pass, the invoker or the poller,
// so it carries no details.
func localTimeout() workflow.LocalActivityOutcome {
	return workflow.LocalActivityOutcome{Kind: workflow.LocalActivityTimedOut, Reason: reasonStartToClose}
}

// minTime is the earlier of two times.
func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}
