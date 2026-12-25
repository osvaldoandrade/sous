package frontend

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// fakeFrontend is a Cadence frontend in the test process: it answers the
// calls of the worker API and the history reads of the workflow API, and
// keeps what it was sent.
type fakeFrontend struct {
	apiv1.UnimplementedWorkerAPIServer
	apiv1.UnimplementedWorkflowAPIServer

	mu       sync.Mutex
	headers  []metadata.MD
	deadline []time.Duration
	requests []any

	activity  *apiv1.PollForActivityTaskResponse
	decision  *apiv1.PollForDecisionTaskResponse
	pages     map[string]*apiv1.GetWorkflowExecutionHistoryResponse
	cancel    bool
	notFound  bool
	heartbeat error
}

func (f *fakeFrontend) seen(ctx context.Context, req any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	md, _ := metadata.FromIncomingContext(ctx)
	f.headers = append(f.headers, md)
	if deadline, ok := ctx.Deadline(); ok {
		f.deadline = append(f.deadline, time.Until(deadline))
	} else {
		f.deadline = append(f.deadline, 0)
	}
	f.requests = append(f.requests, req)
	if f.notFound {
		return status.Error(codes.NotFound, "EntityNotExistsError")
	}
	return nil
}

func (f *fakeFrontend) last() any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[len(f.requests)-1]
}

func (f *fakeFrontend) PollForActivityTask(ctx context.Context, req *apiv1.PollForActivityTaskRequest) (*apiv1.PollForActivityTaskResponse, error) {
	if err := f.seen(ctx, req); err != nil {
		return nil, err
	}
	if f.activity == nil {
		return &apiv1.PollForActivityTaskResponse{}, nil
	}
	return f.activity, nil
}

func (f *fakeFrontend) RespondActivityTaskCompleted(ctx context.Context, req *apiv1.RespondActivityTaskCompletedRequest) (*apiv1.RespondActivityTaskCompletedResponse, error) {
	return &apiv1.RespondActivityTaskCompletedResponse{}, f.seen(ctx, req)
}

func (f *fakeFrontend) RespondActivityTaskFailed(ctx context.Context, req *apiv1.RespondActivityTaskFailedRequest) (*apiv1.RespondActivityTaskFailedResponse, error) {
	return &apiv1.RespondActivityTaskFailedResponse{}, f.seen(ctx, req)
}

func (f *fakeFrontend) RespondActivityTaskCanceled(ctx context.Context, req *apiv1.RespondActivityTaskCanceledRequest) (*apiv1.RespondActivityTaskCanceledResponse, error) {
	return &apiv1.RespondActivityTaskCanceledResponse{}, f.seen(ctx, req)
}

func (f *fakeFrontend) RecordActivityTaskHeartbeat(ctx context.Context, req *apiv1.RecordActivityTaskHeartbeatRequest) (*apiv1.RecordActivityTaskHeartbeatResponse, error) {
	if err := f.seen(ctx, req); err != nil {
		return nil, err
	}
	return &apiv1.RecordActivityTaskHeartbeatResponse{CancelRequested: f.cancel}, f.heartbeat
}

func (f *fakeFrontend) PollForDecisionTask(ctx context.Context, req *apiv1.PollForDecisionTaskRequest) (*apiv1.PollForDecisionTaskResponse, error) {
	if err := f.seen(ctx, req); err != nil {
		return nil, err
	}
	if f.decision == nil {
		return &apiv1.PollForDecisionTaskResponse{}, nil
	}
	return f.decision, nil
}

func (f *fakeFrontend) RespondDecisionTaskCompleted(ctx context.Context, req *apiv1.RespondDecisionTaskCompletedRequest) (*apiv1.RespondDecisionTaskCompletedResponse, error) {
	return &apiv1.RespondDecisionTaskCompletedResponse{}, f.seen(ctx, req)
}

func (f *fakeFrontend) RespondDecisionTaskFailed(ctx context.Context, req *apiv1.RespondDecisionTaskFailedRequest) (*apiv1.RespondDecisionTaskFailedResponse, error) {
	return &apiv1.RespondDecisionTaskFailedResponse{}, f.seen(ctx, req)
}

func (f *fakeFrontend) GetWorkflowExecutionHistory(ctx context.Context, req *apiv1.GetWorkflowExecutionHistoryRequest) (*apiv1.GetWorkflowExecutionHistoryResponse, error) {
	if err := f.seen(ctx, req); err != nil {
		return nil, err
	}
	return f.pages[string(req.GetNextPageToken())], nil
}

// serve starts the frontend on a loopback port and returns a client of it.
func serve(t *testing.T, f *fakeFrontend) *Client {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	apiv1.RegisterWorkerAPIServer(server, f)
	apiv1.RegisterWorkflowAPIServer(server, f)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	client, err := New(Options{Addr: lis.Addr().String(), Identity: "sous-test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// Every call names the service, the caller and the encoding, as the RPC layer
// of the frontend requires, and has a deadline: the long poll's is longer
// than the frontend holds a poll, the others' are short.
func TestEveryCallCarriesTheHeadersAndADeadline(t *testing.T) {
	f := &fakeFrontend{}
	client := serve(t, f)
	ctx := context.Background()
	if task, err := client.PollActivityTask(ctx, cadence.PollRequest{Domain: "d", Tasklist: "tl"}); err != nil || task != nil {
		t.Fatalf("an empty poll = %+v, %v; want no task and no error", task, err)
	}
	if err := client.RespondActivityCompleted(ctx, []byte("tok"), []byte("r")); err != nil {
		t.Fatal(err)
	}
	for i, md := range f.headers {
		for name, want := range map[string]string{"rpc-service": "cadence-frontend", "rpc-caller": "sous", "rpc-encoding": "proto"} {
			if got := md.Get(name); len(got) != 1 || got[0] != want {
				t.Errorf("call %d: %s = %q, want %q", i, name, got, want)
			}
		}
	}
	if poll := f.deadline[0]; poll < time.Minute || poll > DefaultPollTimeout {
		t.Errorf("the long poll had %v to run, want more than the minute the frontend holds it", poll)
	}
	if respond := f.deadline[1]; respond <= 0 || respond > DefaultCallTimeout {
		t.Errorf("the answer had %v to run, want at most %v", respond, DefaultCallTimeout)
	}
	poll, ok := f.requests[0].(*apiv1.PollForActivityTaskRequest)
	if !ok || poll.GetDomain() != "d" || poll.GetTaskList().GetName() != "tl" || poll.GetIdentity() != "sous-test" {
		t.Fatalf("poll request = %+v", f.requests[0])
	}
}

func TestAnActivityTaskAndItsAnswers(t *testing.T) {
	f := &fakeFrontend{activity: &apiv1.PollForActivityTaskResponse{
		TaskToken:         []byte("tok-1"),
		WorkflowExecution: &apiv1.WorkflowExecution{WorkflowId: "wf", RunId: "run"},
		WorkflowType:      &apiv1.WorkflowType{Name: "Flow"},
		ActivityId:        "act-0",
		ActivityType:      &apiv1.ActivityType{Name: "Charge"},
		Input:             &apiv1.Payload{Data: []byte(`{"n":1}`)},
		Attempt:           2,
		HeartbeatTimeout:  durationpb.New(5 * time.Second),
		WorkflowDomain:    "payments",
	}}
	client := serve(t, f)
	ctx := context.Background()
	task, err := client.PollActivityTask(ctx, cadence.PollRequest{Domain: "d", Tasklist: "tl", Identity: "worker-1"})
	if err != nil {
		t.Fatal(err)
	}
	want := cadence.ActivityTask{
		TaskToken: []byte("tok-1"), Domain: "payments", Tasklist: "tl", WorkflowID: "wf", RunID: "run", WorkflowType: "Flow",
		ActivityID: "act-0", ActivityType: "Charge", Attempt: 2, Input: []byte(`{"n":1}`), HeartbeatTimeout: 5 * time.Second,
	}
	if string(task.TaskToken) != "tok-1" || task.Domain != want.Domain || task.ActivityType != want.ActivityType || task.Attempt != 2 ||
		string(task.Input) != `{"n":1}` || task.HeartbeatTimeout != want.HeartbeatTimeout || task.WorkflowType != "Flow" || task.RunID != "run" {
		t.Fatalf("task = %+v, want %+v", task, want)
	}
	if got := f.last().(*apiv1.PollForActivityTaskRequest).GetIdentity(); got != "worker-1" {
		t.Fatalf("the poll named itself %q, want the binding's worker-1", got)
	}

	if err := client.RespondActivityFailed(ctx, []byte("tok-1"), "error", []byte(`{"m":1}`)); err != nil {
		t.Fatal(err)
	}
	failed := f.last().(*apiv1.RespondActivityTaskFailedRequest)
	if string(failed.GetTaskToken()) != "tok-1" || failed.GetFailure().GetReason() != "error" || string(failed.GetFailure().GetDetails()) != `{"m":1}` || failed.GetIdentity() != "sous-test" {
		t.Fatalf("failed = %+v", failed)
	}
	if err := client.RespondActivityCanceled(ctx, []byte("tok-1"), []byte("why")); err != nil {
		t.Fatal(err)
	}
	if canceled := f.last().(*apiv1.RespondActivityTaskCanceledRequest); string(canceled.GetDetails().GetData()) != "why" {
		t.Fatalf("canceled = %+v", canceled)
	}
	if err := client.RespondActivityCompleted(ctx, []byte("tok-1"), []byte("result")); err != nil {
		t.Fatal(err)
	}
	if completed := f.last().(*apiv1.RespondActivityTaskCompletedRequest); string(completed.GetResult().GetData()) != "result" {
		t.Fatalf("completed = %+v", completed)
	}
}

func TestAHeartbeatReportsACancellation(t *testing.T) {
	f := &fakeFrontend{}
	client := serve(t, f)
	ctx := context.Background()
	if cancelled, err := client.RecordActivityTaskHeartbeat(ctx, []byte("tok"), []byte(`{"step":1}`)); err != nil || cancelled {
		t.Fatalf("heartbeat = %v, %v; want not cancelled", cancelled, err)
	}
	if hb := f.last().(*apiv1.RecordActivityTaskHeartbeatRequest); string(hb.GetDetails().GetData()) != `{"step":1}` || string(hb.GetTaskToken()) != "tok" {
		t.Fatalf("heartbeat request = %+v", hb)
	}
	f.cancel = true
	if cancelled, err := client.RecordActivityTaskHeartbeat(ctx, []byte("tok"), nil); err != nil || !cancelled {
		t.Fatalf("heartbeat = %v, %v; want cancelled", cancelled, err)
	}
}

// A task the frontend no longer has is cadence.ErrTaskNotFound, whatever the
// call.
func TestATaskThatIsGoneIsNotFound(t *testing.T) {
	f := &fakeFrontend{notFound: true}
	client := serve(t, f)
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"completed": func() error { return client.RespondActivityCompleted(ctx, []byte("t"), nil) },
		"heartbeat": func() error { _, err := client.RecordActivityTaskHeartbeat(ctx, []byte("t"), nil); return err },
		"decision":  func() error { return client.RespondDecisionTaskFailed(ctx, []byte("t"), nil) },
	} {
		if err := call(); !errors.Is(err, cadence.ErrTaskNotFound) {
			t.Errorf("%s: %v, want ErrTaskNotFound", name, err)
		}
	}
}

func event(id int64, attrs any) *apiv1.HistoryEvent {
	ev := &apiv1.HistoryEvent{EventId: id, EventTime: timestamppb.New(time.Unix(id, 0))}
	switch a := attrs.(type) {
	case *apiv1.WorkflowExecutionStartedEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: a}
	case *apiv1.DecisionTaskStartedEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_DecisionTaskStartedEventAttributes{DecisionTaskStartedEventAttributes: a}
	case *apiv1.ActivityTaskScheduledEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: a}
	case *apiv1.ActivityTaskTimedOutEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_ActivityTaskTimedOutEventAttributes{ActivityTaskTimedOutEventAttributes: a}
	case *apiv1.TimerFiredEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: a}
	case *apiv1.WorkflowExecutionSignaledEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: a}
	}
	return ev
}

// A decision task comes with the whole history of its run: the pages after
// the first are read before the task is handed over.
func TestADecisionTaskComesWithEveryPageOfItsHistory(t *testing.T) {
	run := &apiv1.WorkflowExecution{WorkflowId: "wf", RunId: "run"}
	f := &fakeFrontend{
		decision: &apiv1.PollForDecisionTaskResponse{
			TaskToken:              []byte("dtok"),
			WorkflowExecution:      run,
			WorkflowType:           &apiv1.WorkflowType{Name: "Flow"},
			PreviousStartedEventId: wrapperspb.Int64(3),
			StartedEventId:         7,
			History: &apiv1.History{Events: []*apiv1.HistoryEvent{
				event(1, &apiv1.WorkflowExecutionStartedEventAttributes{Input: &apiv1.Payload{Data: []byte(`{"a":1}`)}}),
				event(3, &apiv1.DecisionTaskStartedEventAttributes{}),
			}},
			NextPageToken: []byte("p2"),
		},
		pages: map[string]*apiv1.GetWorkflowExecutionHistoryResponse{
			"p2": {History: &apiv1.History{Events: []*apiv1.HistoryEvent{
				event(5, &apiv1.ActivityTaskScheduledEventAttributes{ActivityId: "act-0", ActivityType: &apiv1.ActivityType{Name: "A"}}),
			}}, NextPageToken: []byte("p3")},
			"p3": {History: &apiv1.History{Events: []*apiv1.HistoryEvent{
				event(6, &apiv1.ActivityTaskTimedOutEventAttributes{ScheduledEventId: 5, TimeoutType: apiv1.TimeoutType_TIMEOUT_TYPE_HEARTBEAT}),
				event(7, &apiv1.WorkflowExecutionSignaledEventAttributes{SignalName: "go", Input: &apiv1.Payload{Data: []byte("1")}}),
			}}},
		},
	}
	client := serve(t, f)
	task, err := client.PollDecisionTask(context.Background(), cadence.PollRequest{Domain: "d", Tasklist: "wf-tl"})
	if err != nil {
		t.Fatal(err)
	}
	if string(task.TaskToken) != "dtok" || task.WorkflowType != "Flow" || task.RunID != "run" || task.PreviousStartedEventID != 3 || task.StartedEventID != 7 {
		t.Fatalf("task = %+v", task)
	}
	want := []cadence.HistoryEvent{
		{ID: 1, Type: cadence.EventWorkflowExecutionStarted, Payload: []byte(`{"a":1}`)},
		{ID: 3, Type: cadence.EventDecisionTaskStarted},
		{ID: 5, Type: cadence.EventActivityTaskScheduled, ActivityID: "act-0", ActivityType: "A"},
		{ID: 6, Type: cadence.EventActivityTaskTimedOut, ScheduledEventID: 5, Reason: "HEARTBEAT"},
		{ID: 7, Type: cadence.EventWorkflowExecutionSignaled, SignalName: "go", Payload: []byte("1")},
	}
	if len(task.History) != len(want) {
		t.Fatalf("history = %+v", task.History)
	}
	for i, ev := range task.History {
		w := want[i]
		if ev.ID != w.ID || ev.Type != w.Type || ev.ActivityID != w.ActivityID || ev.ActivityType != w.ActivityType ||
			ev.ScheduledEventID != w.ScheduledEventID || ev.Reason != w.Reason || ev.SignalName != w.SignalName ||
			string(ev.Payload) != string(w.Payload) || !ev.Time.Equal(time.Unix(w.ID, 0)) {
			t.Errorf("event %d = %+v, want %+v", i, ev, w)
		}
	}
}

func TestTheDecisionsGoOnTheWire(t *testing.T) {
	f := &fakeFrontend{}
	client := serve(t, f)
	decisions := []cadence.Decision{
		{Type: cadence.DecisionScheduleActivityTask, ScheduleActivityTask: &cadence.ScheduleActivityTaskDecision{
			ActivityID: "act-0", ActivityType: "A", Input: []byte("in"), StartToCloseTimeout: time.Minute, ScheduleToStartTimeout: 2 * time.Minute,
			HeartbeatTimeout: 5 * time.Second, Tasklist: "acts",
			RetryPolicy: &cadence.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumAttempts: 3, NonRetriableErrorReasons: []string{"bad"}},
		}},
		{Type: cadence.DecisionStartTimer, StartTimer: &cadence.StartTimerDecision{TimerID: "timer-0", StartToFire: 3 * time.Second}},
		{Type: cadence.DecisionRecordMarker, RecordMarker: &cadence.RecordMarkerDecision{MarkerName: "SideEffect", Details: []byte("v")}},
		{Type: cadence.DecisionFailWorkflowExecution, FailWorkflowExecution: &cadence.FailWorkflowDecision{Reason: "no", Details: []byte("d")}},
		{Type: cadence.DecisionCompleteWorkflowExecution, CompleteWorkflowExecution: &cadence.CompleteWorkflowDecision{Result: []byte("r")}},
	}
	if err := client.RespondDecisionTaskCompleted(context.Background(), []byte("dtok"), decisions, nil); err != nil {
		t.Fatal(err)
	}
	wire := f.last().(*apiv1.RespondDecisionTaskCompletedRequest).GetDecisions()
	if len(wire) != 5 {
		t.Fatalf("%d decisions on the wire", len(wire))
	}
	schedule := wire[0].GetScheduleActivityTaskDecisionAttributes()
	if schedule.GetActivityId() != "act-0" || schedule.GetActivityType().GetName() != "A" || string(schedule.GetInput().GetData()) != "in" ||
		schedule.GetStartToCloseTimeout().AsDuration() != time.Minute || schedule.GetScheduleToStartTimeout().AsDuration() != 2*time.Minute ||
		schedule.GetScheduleToCloseTimeout() != nil || schedule.GetHeartbeatTimeout().AsDuration() != 5*time.Second || schedule.GetTaskList().GetName() != "acts" ||
		schedule.GetRetryPolicy().GetMaximumAttempts() != 3 || schedule.GetRetryPolicy().GetNonRetryableErrorReasons()[0] != "bad" {
		t.Fatalf("schedule = %+v", schedule)
	}
	if timer := wire[1].GetStartTimerDecisionAttributes(); timer.GetTimerId() != "timer-0" || timer.GetStartToFireTimeout().AsDuration() != 3*time.Second {
		t.Fatalf("timer = %+v", timer)
	}
	if marker := wire[2].GetRecordMarkerDecisionAttributes(); marker.GetMarkerName() != "SideEffect" || string(marker.GetDetails().GetData()) != "v" {
		t.Fatalf("marker = %+v", marker)
	}
	if failed := wire[3].GetFailWorkflowExecutionDecisionAttributes(); failed.GetFailure().GetReason() != "no" {
		t.Fatalf("fail = %+v", failed)
	}
	if done := wire[4].GetCompleteWorkflowExecutionDecisionAttributes(); string(done.GetResult().GetData()) != "r" {
		t.Fatalf("complete = %+v", done)
	}
	if err := client.RespondDecisionTaskCompleted(context.Background(), []byte("dtok"), []cadence.Decision{{Type: cadence.DecisionStartTimer}}, nil); err == nil {
		t.Fatal("a decision without its attributes was sent")
	}
}

func TestAFailedDecisionSaysTheWorkflowFailed(t *testing.T) {
	f := &fakeFrontend{}
	client := serve(t, f)
	if err := client.RespondDecisionTaskFailed(context.Background(), []byte("dtok"), []byte("boom")); err != nil {
		t.Fatal(err)
	}
	failed := f.last().(*apiv1.RespondDecisionTaskFailedRequest)
	if failed.GetCause() != apiv1.DecisionTaskFailedCause_DECISION_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE || string(failed.GetDetails().GetData()) != "boom" {
		t.Fatalf("failed = %+v", failed)
	}
}

func TestTheAddressGetsTheDefaultPort(t *testing.T) {
	for addr, want := range map[string]string{"cadence": "cadence:7833", "cadence:7933": "cadence:7933", "10.0.0.1": "10.0.0.1:7833"} {
		if got, err := withDefaultPort(addr); err != nil || got != want {
			t.Errorf("withDefaultPort(%q) = %q, %v; want %q", addr, got, err, want)
		}
	}
	if _, err := New(Options{}); err == nil {
		t.Fatal("a client without an address was built")
	}
}
