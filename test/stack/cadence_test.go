//go:build stack && cadence

package stack

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// The tests of this file run Sous against a real Cadence: `make stack-up`
// and `make cadence-up`, then `make test-cadence`. The workflows that
// schedule the activities are decided by the test itself, over the gRPC API
// of Cadence, so that only the activity side of Sous is under test.

const echoActivity = `export default function(event, ctx) {
  return { statusCode: 200, body: JSON.stringify({
    input: event.input.raw_base64, codec: event.input.codec, trigger: ctx.trigger.type,
    activityType: ctx.trigger.source.activityType, workflowId: ctx.trigger.source.workflowId,
  }) }
}`

// A workflow schedules an activity on the task list of a worker binding; the
// poller takes it, runs the function on the invoker with the activity's
// input, and Cadence records the function's response as the result.
func TestCadenceRunsAnActivity(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	function, acts, decider := unique("cad-echo"), unique("acts"), unique("decide")
	in.publishCadence(function, echoActivity, "", 10_000)
	in.bind(unique("w-echo"), acts, "activity", map[string]string{"Echo": function})

	run := c.start("EchoFlow", decider, nil)
	c.decide(decider, func([]*apiv1.HistoryEvent) []*apiv1.Decision {
		return []*apiv1.Decision{scheduleActivity("a1", "Echo", acts, map[string]string{"greeting": "hello"}, activityOptions{})}
	})
	c.decide(decider, func([]*apiv1.HistoryEvent) []*apiv1.Decision { return []*apiv1.Decision{completeWorkflow()} })
	events := c.awaitClosed(run)

	done, ok := outcomes(events)["a1"]
	if !ok || done.name != "ActivityTaskCompleted" {
		t.Fatalf("the activity ended as %+v", done)
	}
	statusCode, body := response(t, done.event)
	var got struct {
		Input, Codec, Trigger, ActivityType, WorkflowID string `json:",omitempty"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil || statusCode != 200 {
		t.Fatalf("the function answered %d %s (%v)", statusCode, body, err)
	}
	input, _ := base64.StdEncoding.DecodeString(got.Input)
	if string(input) != `{"greeting":"hello"}` || got.Codec != "json" || got.Trigger != "cadence" || got.ActivityType != "Echo" || got.WorkflowID != run.GetWorkflowId() {
		t.Fatalf("the function saw %+v (input %s)", got, input)
	}
}

const heartbeatingActivity = `export default function() {
  const end = Date.now() + 5000;
  let beats = 0;
  while (Date.now() < end) {
    cs.cadence.heartbeat({ beats: beats++ });
  }
  return { statusCode: 200, body: String(beats) };
}`

const silentActivity = `export default function() {
  const end = Date.now() + 5000;
  let spins = 0;
  while (Date.now() < end) { spins++ }
  return { statusCode: 200, body: String(spins) };
}`

// An activity that runs longer than its heartbeat timeout lives on as long
// as its function sends heartbeats, which Cadence keeps as the progress of
// the activity; the same activity without heartbeats times out.
func TestCadenceRecordsHeartbeats(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	beating, silent, acts, decider := unique("cad-beat"), unique("cad-silent"), unique("acts"), unique("decide")
	in.publishCadence(beating, heartbeatingActivity, "", 20_000)
	in.publishCadence(silent, silentActivity, "", 20_000)
	in.bind(unique("w-beat"), acts, "activity", map[string]string{"Beating": beating, "Silent": silent})

	run := c.start("HeartbeatFlow", decider, nil)
	opts := activityOptions{heartbeat: 2 * time.Second}
	c.decide(decider, func([]*apiv1.HistoryEvent) []*apiv1.Decision {
		return []*apiv1.Decision{
			scheduleActivity("beating", "Beating", acts, nil, opts),
			scheduleActivity("silent", "Silent", acts, nil, opts),
		}
	})
	// While the activity runs, Cadence has its last heartbeat.
	c.eventually("a heartbeat with details", 15*time.Second, func() error {
		resp, err := call(10*time.Second, func(ctx context.Context) (*apiv1.DescribeWorkflowExecutionResponse, error) {
			return c.workflow.DescribeWorkflowExecution(ctx, &apiv1.DescribeWorkflowExecutionRequest{Domain: testDomain, WorkflowExecution: run})
		})
		if err != nil {
			return err
		}
		for _, pending := range resp.GetPendingActivities() {
			if pending.GetActivityId() == "beating" && strings.Contains(string(pending.GetHeartbeatDetails().GetData()), `"beats"`) {
				return nil
			}
		}
		return errNotYet
	})
	var ended map[string]outcome
	for len(ended) < 2 {
		c.decide(decider, func(events []*apiv1.HistoryEvent) []*apiv1.Decision {
			if ended = outcomes(events); len(ended) < 2 {
				return nil
			}
			return []*apiv1.Decision{completeWorkflow()}
		})
	}
	if got := ended["beating"]; got.name != "ActivityTaskCompleted" {
		t.Fatalf("the activity that sent heartbeats ended as %s", got.name)
	}
	timedOut := ended["silent"]
	if timedOut.name != "ActivityTaskTimedOut" || timedOut.event.GetActivityTaskTimedOutEventAttributes().GetTimeoutType() != apiv1.TimeoutType_TIMEOUT_TYPE_HEARTBEAT {
		t.Fatalf("the activity without heartbeats ended as %s %v", timedOut.name, timedOut.event)
	}
	c.awaitClosed(run)
}

const cancelableActivity = `export default function() {
  const end = Date.now() + 20000;
  try {
    while (Date.now() < end) { cs.cadence.heartbeat({ working: true }) }
  } catch (e) {
    cs.log.info("stopping: " + e.message);
    throw e;
  }
  return { statusCode: 200, body: "never canceled" };
}`

// When the workflow requests the cancellation of an activity, the next
// heartbeat tells the function, which stops, and the poller answers the
// activity as canceled.
func TestCadenceCancelsAnActivity(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	function, acts, decider := unique("cad-cancel"), unique("acts"), unique("decide")
	in.publishCadence(function, cancelableActivity, "", 30_000)
	in.bind(unique("w-cancel"), acts, "activity", map[string]string{"Long": function})

	run := c.start("CancelFlow", decider, nil)
	c.decide(decider, func([]*apiv1.HistoryEvent) []*apiv1.Decision {
		return []*apiv1.Decision{scheduleActivity("long", "Long", acts, nil, activityOptions{heartbeat: 5 * time.Second})}
	})
	// Cadence cancels an activity no poller has started by itself, without
	// Sous: the request waits until the function runs, and a signal gives
	// the decider the decision task that sends it.
	c.eventually("the activity started", 30*time.Second, func() error {
		resp, err := call(10*time.Second, func(ctx context.Context) (*apiv1.DescribeWorkflowExecutionResponse, error) {
			return c.workflow.DescribeWorkflowExecution(ctx, &apiv1.DescribeWorkflowExecutionRequest{Domain: testDomain, WorkflowExecution: run})
		})
		if err != nil {
			return err
		}
		for _, pending := range resp.GetPendingActivities() {
			if pending.GetActivityId() == "long" && pending.GetState() == apiv1.PendingActivityState_PENDING_ACTIVITY_STATE_STARTED {
				return nil
			}
		}
		return errNotYet
	})
	c.signal(run, "give-up", nil)
	canceled := false
	for !canceled {
		c.decide(decider, func(events []*apiv1.HistoryEvent) []*apiv1.Decision {
			switch {
			case outcomes(events)["long"].name != "":
				canceled = true
				return []*apiv1.Decision{completeWorkflow()}
			case !hasCancelRequest(events):
				return []*apiv1.Decision{cancelActivity("long")}
			}
			return nil
		})
	}
	events := c.awaitClosed(run)
	got := outcomes(events)["long"]
	if got.name != "ActivityTaskCanceled" {
		t.Fatalf("the activity ended as %s", got.name)
	}
	if details := string(got.event.GetActivityTaskCanceledEventAttributes().GetDetails().GetData()); !strings.Contains(details, "ActivityCanceled") {
		t.Fatalf("the details of the cancellation are %q", details)
	}
}

func hasCancelRequest(events []*apiv1.HistoryEvent) bool {
	for _, ev := range events {
		if ev.GetActivityTaskCancelRequestedEventAttributes() != nil {
			return true
		}
	}
	return false
}

const flakyActivity = `export default function(event, ctx) {
  if (ctx.trigger.source.attempt < 1) throw new Error("the first attempt fails");
  return { statusCode: 200, body: "attempt " + ctx.trigger.source.attempt };
}`

const failingActivity = `export default function() {
  throw new Error("this activity always fails");
}`

// A function that throws fails its activity, which Cadence retries by the
// retry policy of the workflow: an activity that fails once then succeeds
// completes, and one that keeps failing fails with the function's error.
func TestCadenceRetriesAFailedActivity(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flaky, failing, acts, decider := unique("cad-flaky"), unique("cad-fail"), unique("acts"), unique("decide")
	in.publishCadence(flaky, flakyActivity, "", 10_000)
	in.publishCadence(failing, failingActivity, "", 10_000)
	in.bind(unique("w-retry"), acts, "activity", map[string]string{"Flaky": flaky, "Failing": failing})

	retry := &apiv1.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 1, MaximumAttempts: 2}
	run := c.start("RetryFlow", decider, nil)
	c.decide(decider, func([]*apiv1.HistoryEvent) []*apiv1.Decision {
		return []*apiv1.Decision{
			scheduleActivity("flaky", "Flaky", acts, nil, activityOptions{retry: retry}),
			scheduleActivity("failing", "Failing", acts, nil, activityOptions{retry: retry}),
		}
	})
	var ended map[string]outcome
	for len(ended) < 2 {
		c.decide(decider, func(events []*apiv1.HistoryEvent) []*apiv1.Decision {
			if ended = outcomes(events); len(ended) < 2 {
				return nil
			}
			return []*apiv1.Decision{completeWorkflow()}
		})
	}
	if got := ended["flaky"]; got.name != "ActivityTaskCompleted" {
		t.Fatalf("the activity that failed once ended as %s", got.name)
	} else if _, body := response(t, got.event); body != "attempt 1" {
		t.Fatalf("the activity completed with %q, want the second attempt's", body)
	}
	failed := ended["failing"]
	if failed.name != "ActivityTaskFailed" {
		t.Fatalf("the activity that kept failing ended as %s", failed.name)
	}
	failure := failed.event.GetActivityTaskFailedEventAttributes().GetFailure()
	if failure.GetReason() != "error" || !strings.Contains(string(failure.GetDetails()), "this activity always fails") {
		t.Fatalf("the activity failed with %q %s", failure.GetReason(), failure.GetDetails())
	}
	c.awaitClosed(run)
}
