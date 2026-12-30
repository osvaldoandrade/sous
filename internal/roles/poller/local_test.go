package poller

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/workflow"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// localStore reads the functions of the tests of local activities: the
// workflow function flow, with the bundle of source, and any other function
// as an activity at version 3, which may run for timeout and allows roles.
func localStore(t *testing.T, source string, timeout time.Duration, roles ...string) *testutil.FakePersistence {
	t.Helper()
	store := newFlowVersions(t, 1, map[int64]string{1: source}).store()
	resolveFlow, flowVersion := store.ResolveVersionFn, store.GetVersionFn
	store.ResolveVersionFn = func(ctx context.Context, tenant, namespace, function, alias string, version int64) (int64, error) {
		if function == "flow" {
			return resolveFlow(ctx, tenant, namespace, function, alias, version)
		}
		return 3, nil
	}
	store.GetVersionFn = func(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error) {
		if function == "flow" {
			return flowVersion(ctx, tenant, namespace, function, version)
		}
		return domain.Version{Version: version, Config: domain.VersionConfig{
			TimeoutMS: int(timeout.Milliseconds()), Authz: domain.VersionAuthz{InvokeCadenceRoles: roles},
		}}, nil
	}
	return store
}

// The bindings of the tests: the workflow binding of the task list flows of
// the domain d1, and the activity binding of the same task list, which maps
// the activity type Charge to the function charge of another namespace.
func localFlowBinding() domain.WorkerBinding {
	binding := flowBinding()
	binding.Domain, binding.Tasklist, binding.Enabled = "d1", "flows", true
	return binding
}

func chargeBinding() domain.WorkerBinding {
	return domain.WorkerBinding{
		Tenant: "t1", Namespace: "billing", Name: "charges", Domain: "d1", Tasklist: "flows", Enabled: true,
		ActivityMap: map[string]domain.Ref{"Charge": {Function: "charge", Alias: "prod"}},
	}
}

// polling makes bindings those p polls, as a refresh of the stored bindings
// does, without their poll loops.
func polling(p *poller, bindings ...domain.WorkerBinding) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, b := range bindings {
		p.running[bindingKey(b)] = &runningBinding{binding: b}
	}
}

// localTask is a decision task of the run run-1 of the workflow type Flow,
// started on the task list flows with timeout for each of its decision tasks.
func localTask(input string, timeout time.Duration) *cadence.DecisionTask {
	started := cadence.HistoryEvent{Type: cadence.EventWorkflowExecutionStarted, Payload: []byte(input), Tasklist: "flows", TaskStartToCloseTimeout: timeout}
	return &cadence.DecisionTask{
		TaskToken: []byte("dtok"), Domain: "d1", WorkflowType: "Flow", WorkflowID: "wf-1", RunID: "run-1",
		History: runHistory(started, decisionEvent),
	}
}

// succeeding is an invoker that keeps the invocations it is asked for and
// answers each with body.
func succeeding(invoked chan<- domain.InvocationRequest, body string) invoke.Invoker {
	return invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		invoked <- req
		return domain.InvocationResult{Status: "success", Result: &domain.FunctionResponse{StatusCode: http.StatusOK, Body: body}}, nil
	})
}

// notInvoked is an invoker that fails the test when it is asked.
func notInvoked(t *testing.T) invoke.Invoker {
	return invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		t.Errorf("the function %s was invoked", req.Ref.Function)
		return domain.InvocationResult{}, errors.New("not expected")
	})
}

var lookup = workflow.LocalActivityRequest{ID: "local-0", ActivityType: "Charge", Tasklist: "flows", Input: []byte(`{"amount":7}`)}

// A workflow that asks for a local activity gets, in the same decision task,
// the result of the function that the activity binding of its task list maps
// the activity type to: the poller invokes it as it invokes the function of
// an activity task, without a task token and with the source saying that the
// activity is local, and answers Cadence with the marker of the outcome
// before what the workflow decided with it.
func TestALocalActivityRunsTheFunctionOfTheActivityBinding(t *testing.T) {
	store := localStore(t, `export default async function(input) {
		const charged = await cs.workflow.executeLocalActivity("Charge", { amount: input.amount });
		return charged.body;
	}`, 30*time.Second, "role:cadence")
	var answered [][]cadence.Decision
	client := &fakeCadenceClient{
		respondDecisionFn: func(_ context.Context, _ []byte, d []cadence.Decision) error {
			answered = append(answered, d)
			return nil
		},
		failDecisionFn: func(_ context.Context, _, details []byte) error {
			t.Errorf("the decision failed: %s", details)
			return nil
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	invoked := make(chan domain.InvocationRequest, 1)
	p.invoker = succeeding(invoked, "charged 7")
	flows, charges := localFlowBinding(), chargeBinding()
	polling(p, flows, charges)

	task := localTask(`{"amount":7}`, 10*time.Second)
	p.answerDecision(t.Context(), flows, p.executor(flows, task, time.Now()), task)

	if len(answered) != 1 || len(answered[0]) != 3 {
		t.Fatalf("Cadence was answered %+v, want the pin, the marker and the completion", answered)
	}
	decisions := answered[0]
	pinOf(t, decisions[0])
	wantMarker := `{"id":"local-0","activityType":"Charge","result":{"statusCode":200,"body":"charged 7"}}`
	if marker := decisions[1].RecordMarker; marker == nil || marker.MarkerName != "LocalActivity" || string(marker.Details) != wantMarker {
		t.Fatalf("the second decision is %+v, want the marker %s", decisions[1], wantMarker)
	}
	if got := completedWith(t, decisions); got != `"charged 7"` {
		t.Fatalf("the run completed with %s", got)
	}

	req := receive(t, invoked, "the invocation of the local activity")
	if req.Tenant != "t1" || req.Namespace != "billing" || req.Ref != (domain.Ref{Function: "charge", Alias: "prod", Version: 3}) {
		t.Fatalf("the invocation runs %s/%s %+v, want the function of the activity binding", req.Tenant, req.Namespace, req.Ref)
	}
	wantSource := map[string]any{
		"domain": "d1", "tasklist": "flows", "workflowId": "wf-1", "runId": "run-1", "activityId": "local-0",
		"activityType": "Charge", "workflowType": "Flow", "attempt": 0, "local": true,
	}
	if req.Trigger.Type != "cadence" || !reflect.DeepEqual(req.Trigger.Source, wantSource) {
		t.Fatalf("trigger = %+v, want a cadence trigger with the source %v", req.Trigger, wantSource)
	}
	if !req.LocalActivity() || !req.CallerWaits() || len(req.CadenceTaskToken) != 0 {
		t.Fatalf("local %v, caller waits %v, task token %q; want a local activity whose caller waits, without a token", req.LocalActivity(), req.CallerWaits(), req.CadenceTaskToken)
	}
	wantEvent := map[string]any{"type": "cadence.activity", "cadence": wantSource, "input": map[string]any{
		"raw_base64": base64.StdEncoding.EncodeToString([]byte(`{"amount":7}`)), "codec": "json", "content_type": "application/json",
	}}
	if !reflect.DeepEqual(req.Event, wantEvent) {
		t.Fatalf("event = %v, want %v", req.Event, wantEvent)
	}
	if req.ActivationID == "" || req.RequestID == "" || !domain.IntersectsRoles([]string{"role:cadence"}, req.Principal) {
		t.Fatalf("invocation = %+v", req)
	}
}

// The function of a local activity is the one a scheduleActivity with the
// same activity type and task list would run: that of an activity binding of
// the workflow's tenant, on the run's domain and the task list, which the
// poller polls. Its codecs are that binding's.
func TestALocalActivityResolvesThroughTheActivityBindingOfItsTaskList(t *testing.T) {
	store := localStore(t, `export default function() {}`, 30*time.Second, "role:cadence")
	disabled := chargeBinding()
	disabled.Name, disabled.Tasklist, disabled.Enabled = "off", "off", false
	disabled.ActivityMap = map[string]domain.Ref{"Charge": {Function: "never"}}
	raw := domain.WorkerBinding{
		Tenant: "t1", Namespace: "n1", Name: "raw", Domain: "d1", Tasklist: "raw", Enabled: true, InputCodec: "raw", OutputCodec: "msgpack",
		ActivityMap: map[string]domain.Ref{"Charge": {Function: "charge-raw", Version: 3}},
	}
	// The bindings below are on the task list flows too, and are not the one:
	// a workflow binding, one of another domain and one of another tenant.
	// They come before it by their keys.
	workflows := localFlowBinding()
	workflows.Namespace, workflows.Name, workflows.ActivityMap = "a", "types", map[string]domain.Ref{"Charge": {Function: "a-workflow"}}
	otherDomain, otherTenant := chargeBinding(), chargeBinding()
	otherDomain.Name, otherDomain.Domain = "a-elsewhere", "d2"
	otherDomain.ActivityMap = map[string]domain.Ref{"Charge": {Function: "of-another-domain"}}
	otherTenant.Name, otherTenant.Tenant = "theirs", "t0"
	otherTenant.ActivityMap = map[string]domain.Ref{"Charge": {Function: "of-another-tenant"}}
	store.ListAllWorkerBindingsFn = func(context.Context) ([]domain.WorkerBinding, error) {
		return []domain.WorkerBinding{workflows, otherDomain, otherTenant, chargeBinding(), raw, disabled}, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waitForTheEnd := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	client := &fakeCadenceClient{
		pollFn: func(ctx context.Context, _, _, _ string) (*cadence.ActivityTask, error) {
			return nil, waitForTheEnd(ctx)
		},
		pollDecisionFn: func(ctx context.Context, _, _, _ string) (*cadence.DecisionTask, error) {
			return nil, waitForTheEnd(ctx)
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	p.domains = domain.CadenceDomains{"t0": {"d1"}, "t1": {"d1", "d2"}}
	if err := p.refreshBindings(ctx); err != nil {
		t.Fatal(err)
	}
	if polled := len(p.running); polled != 5 {
		t.Fatalf("the poller polls %d bindings, want every one but the disabled", polled)
	}
	invoked := make(chan domain.InvocationRequest, 1)
	p.invoker = succeeding(invoked, "ok")
	run := p.localActivities(localFlowBinding(), localTask(`{}`, 10*time.Second), time.Now())

	if got := run(ctx, lookup); got.Kind != "" || string(got.Result) != `{"statusCode":200,"body":"ok"}` {
		t.Fatalf("on the workflow's task list: %+v (%s)", got, got.Result)
	}
	if req := receive(t, invoked, "the invocation"); req.Ref.Function != "charge" || req.Namespace != "billing" {
		t.Fatalf("on the workflow's task list the poller ran %s/%s", req.Namespace, req.Ref.Function)
	}

	onRaw := lookup
	onRaw.Tasklist = "raw"
	got := run(ctx, onRaw)
	var response domain.FunctionResponse
	if err := msgpack.Unmarshal(got.Result, &response); got.Kind != "" || err != nil || response.Body != "ok" {
		t.Fatalf("on the task list raw: %+v (%v), want the response in msgpack, the output codec of its binding", got, err)
	}
	req := receive(t, invoked, "the invocation")
	input, _ := req.Event.(map[string]any)["input"].(map[string]any)
	if req.Ref.Function != "charge-raw" || input["codec"] != "raw" {
		t.Fatalf("on the task list raw the poller ran %s with the input %v", req.Ref.Function, input)
	}
}

// A local activity that no activity binding maps to a function fails as an
// activity task that the binding does not map does, with the reason
// mapping_not_found, and so does one whose function cannot be resolved, with
// the reason of its failure; nothing is invoked.
func TestALocalActivityWithoutAFunctionFails(t *testing.T) {
	for name, tc := range map[string]struct {
		request func(workflow.LocalActivityRequest) workflow.LocalActivityRequest
		roles   []string
		want    workflow.LocalActivityOutcome
	}{
		"a type the binding does not map": {
			request: func(r workflow.LocalActivityRequest) workflow.LocalActivityRequest {
				r.ActivityType = "Refund"
				return r
			},
			roles: []string{"role:cadence"},
			want:  workflow.LocalActivityOutcome{Kind: workflow.LocalActivityFailed, Reason: "mapping_not_found", Details: []byte("activity not mapped")},
		},
		"a task list without an activity binding": {
			request: func(r workflow.LocalActivityRequest) workflow.LocalActivityRequest { r.Tasklist = "nobody"; return r },
			roles:   []string{"role:cadence"},
			want: workflow.LocalActivityOutcome{
				Kind: workflow.LocalActivityFailed, Reason: "mapping_not_found",
				Details: []byte(`no activity binding of the task list "nobody" of the domain "d1"`),
			},
		},
		"a version that does not allow the poller": {
			request: func(r workflow.LocalActivityRequest) workflow.LocalActivityRequest { return r },
			roles:   []string{"role:another"},
			want:    workflow.LocalActivityOutcome{Kind: workflow.LocalActivityFailed, Reason: "role_missing", Details: []byte("invoke_cadence_roles missing")},
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestPoller(localStore(t, `export default function() {}`, 30*time.Second, tc.roles...), &testutil.FakeMessaging{}, &fakeCadenceClient{})
			p.invoker = notInvoked(t)
			polling(p, localFlowBinding(), chargeBinding())
			run := p.localActivities(localFlowBinding(), localTask(`{}`, 10*time.Second), time.Now())
			if got := run(t.Context(), tc.request(lookup)); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("outcome = %+v (%s), want %+v (%s)", got, got.Details, tc.want, tc.want.Details)
			}
		})
	}
}

// A function that fails, and an invocation that could not run, fail the local
// activity with the reason and the details an activity task is failed with.
func TestALocalActivityFailsAsItsFunctionDoes(t *testing.T) {
	boom := &domain.InvocationError{Type: "Exception", Message: "boom"}
	for name, tc := range map[string]struct {
		result domain.InvocationResult
		err    error
		want   workflow.LocalActivityOutcome
	}{
		"the function threw": {
			result: domain.InvocationResult{Status: "error", Error: boom},
			want:   workflow.LocalActivityOutcome{Kind: workflow.LocalActivityFailed, Reason: "error", Details: []byte(`{"type":"Exception","message":"boom"}`)},
		},
		"the invocation did not run": {
			err: errors.New("the invoker is at its limit"),
			want: workflow.LocalActivityOutcome{
				Kind: workflow.LocalActivityFailed, Reason: "error", Details: []byte(`{"type":"InvokeFailed","message":"the invoker is at its limit"}`),
			},
		},
		"the function ran past its deadline": {
			result: domain.InvocationResult{Status: "timeout", Error: &domain.InvocationError{Type: "Timeout", Message: "deadline exceeded"}},
			want:   workflow.LocalActivityOutcome{Kind: workflow.LocalActivityTimedOut, Reason: "START_TO_CLOSE"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestPoller(localStore(t, `export default function() {}`, 30*time.Second, "role:cadence"), &testutil.FakeMessaging{}, &fakeCadenceClient{})
			p.invoker = invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
				return tc.result, tc.err
			})
			polling(p, localFlowBinding(), chargeBinding())
			run := p.localActivities(localFlowBinding(), localTask(`{}`, 10*time.Second), time.Now())
			if got := run(t.Context(), lookup); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("outcome = %+v (%s), want %+v (%s)", got, got.Details, tc.want, tc.want.Details)
			}
		})
	}
}

// A local activity ends within its decision task. Its function must end by
// the least of its own timeout, the timeout the workflow gave the local
// activity, and the decision task's timeout, counted from when the poller
// took the task, less the margin that is left to answer Cadence.
func TestTheDeadlineOfALocalActivityIsBoundedByItsDecisionTask(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for name, tc := range map[string]struct {
		function, decision, startToClose time.Duration
		// took is how long before now the poller took the decision task.
		took time.Duration
		want time.Duration
	}{
		"by the decision task":            {function: 30 * time.Second, decision: 10 * time.Second, want: 8 * time.Second},
		"by a decision task taken before": {function: 30 * time.Second, decision: 10 * time.Second, took: 3 * time.Second, want: 5 * time.Second},
		"by a long decision task":         {function: 60 * time.Second, decision: 60 * time.Second, want: 58 * time.Second},
		"by a short decision task":        {function: 30 * time.Second, decision: time.Second, want: 800 * time.Millisecond},
		"by a run that names no timeout":  {function: 30 * time.Second, want: 8 * time.Second},
		"by the function's own timeout":   {function: 500 * time.Millisecond, decision: 10 * time.Second, want: 500 * time.Millisecond},
		"by the workflow's timeout":       {function: 30 * time.Second, decision: 10 * time.Second, startToClose: 300 * time.Millisecond, want: 300 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestPoller(localStore(t, `export default function() {}`, tc.function, "role:cadence"), &testutil.FakeMessaging{}, &fakeCadenceClient{})
			p.now = func() time.Time { return now }
			invoked := make(chan domain.InvocationRequest, 1)
			p.invoker = succeeding(invoked, "ok")
			polling(p, localFlowBinding(), chargeBinding())
			req := lookup
			req.StartToCloseTimeout = tc.startToClose
			if got := p.localActivities(localFlowBinding(), localTask(`{}`, tc.decision), now.Add(-tc.took))(t.Context(), req); got.Kind != "" {
				t.Fatalf("outcome = %+v", got)
			}
			if got := time.UnixMilli(receive(t, invoked, "the invocation").DeadlineMS).Sub(now); got != tc.want {
				t.Fatalf("the function must end %v from now, want %v", got, tc.want)
			}
		})
	}
}

// A local activity whose function has not answered when the decision task
// must be answered times out, as one whose time is up before it starts does:
// START_TO_CLOSE, which the poller does not wait past, whatever the invoker
// does.
func TestALocalActivityTimesOutWithItsDecisionTask(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	timedOut := workflow.LocalActivityOutcome{Kind: workflow.LocalActivityTimedOut, Reason: "START_TO_CLOSE"}
	p := newTestPoller(localStore(t, `export default function() {}`, 30*time.Second, "role:cadence"), &testutil.FakeMessaging{}, &fakeCadenceClient{})
	p.now = func() time.Time { return now }
	polling(p, localFlowBinding(), chargeBinding())

	// The decision task of ten seconds was taken 7.9 s ago: the function has
	// a tenth of a second left, and the poller waits a second for its
	// outcome, half the margin.
	invoked, release := make(chan domain.InvocationRequest, 1), make(chan struct{})
	p.invoker = invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		invoked <- req
		<-release
		return domain.InvocationResult{Status: "success"}, nil
	})
	began := time.Now()
	got := p.localActivities(localFlowBinding(), localTask(`{}`, 10*time.Second), now.Add(-7900*time.Millisecond))(t.Context(), lookup)
	close(release)
	if !reflect.DeepEqual(got, timedOut) {
		t.Fatalf("outcome = %+v, want %+v", got, timedOut)
	}
	if waited := time.Since(began); waited < time.Second {
		t.Fatalf("the poller waited %v for the function, want the second the decision task leaves", waited)
	}
	if left := time.UnixMilli(receive(t, invoked, "the invocation").DeadlineMS).Sub(now); left != 100*time.Millisecond {
		t.Fatalf("the function had %v, want 100ms", left)
	}

	// A decision task taken too long ago leaves no time: nothing runs.
	p.invoker = notInvoked(t)
	if got := p.localActivities(localFlowBinding(), localTask(`{}`, 10*time.Second), now.Add(-8*time.Second))(t.Context(), lookup); !reflect.DeepEqual(got, timedOut) {
		t.Fatalf("without time left: outcome = %+v, want %+v", got, timedOut)
	}
}

// A decision task that Cadence tries again asks for its local activities
// again, and each is the activation it was: the invoker answers a finished
// one from its record and does not run the function twice. Another run,
// another local activity of the run, and another call under the same name
// are other activations.
func TestALocalActivityOfADecisionTriedAgainIsTheSameActivation(t *testing.T) {
	p := newTestPoller(localStore(t, `export default function() {}`, 30*time.Second, "role:cadence"), &testutil.FakeMessaging{}, &fakeCadenceClient{})
	invoked := make(chan domain.InvocationRequest, 1)
	p.invoker = succeeding(invoked, "ok")
	polling(p, localFlowBinding(), chargeBinding())
	activationOf := func(task *cadence.DecisionTask, req workflow.LocalActivityRequest) string {
		t.Helper()
		if got := p.localActivities(localFlowBinding(), task, time.Now())(t.Context(), req); got.Kind != "" {
			t.Fatalf("outcome = %+v", got)
		}
		return receive(t, invoked, "the invocation").ActivationID
	}
	first := activationOf(localTask(`{}`, 10*time.Second), lookup)
	again := localTask(`{}`, 10*time.Second)
	again.TaskToken, again.Attempt = []byte("the-token-of-the-second-attempt"), 1
	if second := activationOf(again, lookup); first == "" || second != first {
		t.Fatalf("the attempts of the decision ran the activations %q and %q, want one", first, second)
	}

	otherRun := localTask(`{}`, 10*time.Second)
	otherRun.RunID = "run-2"
	next, otherType, otherInput := lookup, lookup, lookup
	next.ID, otherInput.Input = "local-1", []byte(`{"amount":8}`)
	otherType.ActivityType = "Charge2"
	charges := chargeBinding()
	charges.ActivityMap["Charge2"] = domain.Ref{Function: "charge", Alias: "prod"}
	polling(p, charges)
	for name, id := range map[string]string{
		"another run":            activationOf(otherRun, lookup),
		"another local activity": activationOf(localTask(`{}`, 10*time.Second), next),
		"another activity type":  activationOf(localTask(`{}`, 10*time.Second), otherType),
		"another input":          activationOf(localTask(`{}`, 10*time.Second), otherInput),
	} {
		if id == first {
			t.Errorf("%s ran the activation of the first", name)
		}
	}
}
