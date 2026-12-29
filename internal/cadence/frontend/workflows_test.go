package frontend

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// fakeWorkflows is the workflow API of a Cadence frontend in the test
// process: it keeps what it was sent, and answers with fail when it is set,
// and otherwise with what the test gave it.
type fakeWorkflows struct {
	apiv1.UnimplementedWorkflowAPIServer

	mu       sync.Mutex
	requests []proto.Message
	fail     error

	runID   string
	answer  *apiv1.QueryWorkflowResponse
	running *apiv1.DescribeWorkflowExecutionResponse
	// histories answers the reads of the close event of a run, by run ID: the
	// responses in order, the last one again once they are used up.
	histories map[string][]*apiv1.GetWorkflowExecutionHistoryResponse
}

func (f *fakeWorkflows) seen(req proto.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, req)
	return f.fail
}

func (f *fakeWorkflows) sent() []proto.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]proto.Message(nil), f.requests...)
}

func (f *fakeWorkflows) StartWorkflowExecution(_ context.Context, req *apiv1.StartWorkflowExecutionRequest) (*apiv1.StartWorkflowExecutionResponse, error) {
	if err := f.seen(req); err != nil {
		return nil, err
	}
	return &apiv1.StartWorkflowExecutionResponse{RunId: f.runID}, nil
}

func (f *fakeWorkflows) SignalWorkflowExecution(_ context.Context, req *apiv1.SignalWorkflowExecutionRequest) (*apiv1.SignalWorkflowExecutionResponse, error) {
	return &apiv1.SignalWorkflowExecutionResponse{}, f.seen(req)
}

func (f *fakeWorkflows) SignalWithStartWorkflowExecution(_ context.Context, req *apiv1.SignalWithStartWorkflowExecutionRequest) (*apiv1.SignalWithStartWorkflowExecutionResponse, error) {
	if err := f.seen(req); err != nil {
		return nil, err
	}
	return &apiv1.SignalWithStartWorkflowExecutionResponse{RunId: f.runID}, nil
}

func (f *fakeWorkflows) QueryWorkflow(_ context.Context, req *apiv1.QueryWorkflowRequest) (*apiv1.QueryWorkflowResponse, error) {
	if err := f.seen(req); err != nil {
		return nil, err
	}
	return f.answer, nil
}

func (f *fakeWorkflows) RequestCancelWorkflowExecution(_ context.Context, req *apiv1.RequestCancelWorkflowExecutionRequest) (*apiv1.RequestCancelWorkflowExecutionResponse, error) {
	return &apiv1.RequestCancelWorkflowExecutionResponse{}, f.seen(req)
}

func (f *fakeWorkflows) TerminateWorkflowExecution(_ context.Context, req *apiv1.TerminateWorkflowExecutionRequest) (*apiv1.TerminateWorkflowExecutionResponse, error) {
	return &apiv1.TerminateWorkflowExecutionResponse{}, f.seen(req)
}

func (f *fakeWorkflows) DescribeWorkflowExecution(_ context.Context, req *apiv1.DescribeWorkflowExecutionRequest) (*apiv1.DescribeWorkflowExecutionResponse, error) {
	if err := f.seen(req); err != nil {
		return nil, err
	}
	return f.running, nil
}

func (f *fakeWorkflows) GetWorkflowExecutionHistory(_ context.Context, req *apiv1.GetWorkflowExecutionHistoryRequest) (*apiv1.GetWorkflowExecutionHistoryResponse, error) {
	if err := f.seen(req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	run := req.GetWorkflowExecution().GetRunId()
	answers := f.histories[run]
	if len(answers) == 0 {
		return &apiv1.GetWorkflowExecutionHistoryResponse{}, nil
	}
	if len(answers) > 1 {
		f.histories[run] = answers[1:]
	}
	return answers[0], nil
}

// serveWorkflows starts f on a loopback port and returns a client of it.
func serveWorkflows(t *testing.T, f *fakeWorkflows) *Client {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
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

// failure is a status of the frontend with the error of Cadence as its
// details, as the frontend fails a call.
func failure(t *testing.T, code codes.Code, message string, details ...protoadapt.MessageV1) error {
	t.Helper()
	st := status.New(code, message)
	if len(details) > 0 {
		var err error
		if st, err = st.WithDetails(details...); err != nil {
			t.Fatal(err)
		}
	}
	return st.Err()
}

// codeOf is the code of the platform err carries, or "" for none.
func codeOf(err error) cserrors.Code {
	var coded *cserrors.CSError
	if errors.As(err, &coded) {
		return coded.Code
	}
	return ""
}

func fullStart() domain.WorkflowStart {
	return domain.WorkflowStart{
		Domain: "orders", WorkflowID: "order-7", WorkflowType: "OrderFlow", TaskList: "orders-tl",
		Input:                               json.RawMessage(`{"sku":"a-1","qty":2}`),
		ExecutionStartToCloseTimeoutSeconds: 3600, TaskStartToCloseTimeoutSeconds: 15,
		WorkflowIDReusePolicy: domain.WorkflowIDReuseRejectDuplicate,
		RetryPolicy: &domain.WorkflowRetryPolicy{
			InitialIntervalSeconds: 1.5, BackoffCoefficient: 2, MaximumIntervalSeconds: 30, MaximumAttempts: 5,
			NonRetriableErrorReasons: []string{"bad-order"}, ExpirationIntervalSeconds: 600,
		},
		CronSchedule: "*/5 * * * *",
		Memo:         map[string]json.RawMessage{"owner": json.RawMessage(`"shop"`), "rank": json.RawMessage(`3`)},
	}
}

// A start goes to the frontend with every member of the start, the identity
// of the client and a request ID of its own, and answers the run Cadence
// started. A start that names no time for its decision tasks gets ten
// seconds, as the clients of Cadence give, and one without input sends none.
func TestAStartSendsEveryMemberOfTheStart(t *testing.T) {
	f := &fakeWorkflows{runID: "run-1"}
	client := serveWorkflows(t, f)
	run, err := client.StartWorkflow(context.Background(), fullStart())
	if err != nil {
		t.Fatal(err)
	}
	if run != (domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"}) {
		t.Fatalf("run = %+v", run)
	}
	req := f.sent()[0].(*apiv1.StartWorkflowExecutionRequest)
	want := &apiv1.StartWorkflowExecutionRequest{
		Domain: "orders", WorkflowId: "order-7", WorkflowType: &apiv1.WorkflowType{Name: "OrderFlow"},
		TaskList:                     &apiv1.TaskList{Name: "orders-tl", Kind: apiv1.TaskListKind_TASK_LIST_KIND_NORMAL},
		Input:                        &apiv1.Payload{Data: []byte(`{"sku":"a-1","qty":2}`)},
		ExecutionStartToCloseTimeout: durationpb.New(time.Hour), TaskStartToCloseTimeout: durationpb.New(15 * time.Second),
		Identity: "sous-test", RequestId: req.GetRequestId(),
		WorkflowIdReusePolicy: apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		RetryPolicy: &apiv1.RetryPolicy{
			InitialInterval: durationpb.New(1500 * time.Millisecond), BackoffCoefficient: 2, MaximumInterval: durationpb.New(30 * time.Second),
			MaximumAttempts: 5, NonRetryableErrorReasons: []string{"bad-order"}, ExpirationInterval: durationpb.New(10 * time.Minute),
		},
		CronSchedule: "*/5 * * * *",
		Memo:         &apiv1.Memo{Fields: map[string]*apiv1.Payload{"owner": {Data: []byte(`"shop"`)}, "rank": {Data: []byte(`3`)}}},
	}
	if !proto.Equal(req, want) {
		t.Fatalf("start request\n got %v\nwant %v", req, want)
	}
	if req.GetRequestId() == "" {
		t.Fatal("the start has no request ID")
	}

	bare := domain.WorkflowStart{Domain: "orders", WorkflowID: "order-8", WorkflowType: "OrderFlow", TaskList: "orders-tl", ExecutionStartToCloseTimeoutSeconds: 60}
	if _, err := client.StartWorkflow(context.Background(), bare); err != nil {
		t.Fatal(err)
	}
	second := f.sent()[1].(*apiv1.StartWorkflowExecutionRequest)
	if second.GetTaskStartToCloseTimeout().AsDuration() != 10*time.Second || second.GetInput() != nil || second.GetRetryPolicy() != nil ||
		second.GetMemo() != nil || second.GetWorkflowIdReusePolicy() != apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_INVALID {
		t.Fatalf("a bare start sent %v", second)
	}
	if second.GetRequestId() == req.GetRequestId() {
		t.Fatal("two starts sent one request ID: Cadence would take the second for the first")
	}
}

// Each policy of reuse of an ID goes to the frontend as the policy of the
// same name; none leaves the choice to Cadence.
func TestTheReusePoliciesAreCadences(t *testing.T) {
	for policy, want := range map[string]apiv1.WorkflowIdReusePolicy{
		"": apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_INVALID,
		domain.WorkflowIDReuseAllowDuplicateFailedOnly: apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		domain.WorkflowIDReuseAllowDuplicate:           apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		domain.WorkflowIDReuseRejectDuplicate:          apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		domain.WorkflowIDReuseTerminateIfRunning:       apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,
	} {
		if got := reusePolicy(policy); got != want {
			t.Errorf("%q goes as %v, want %v", policy, got, want)
		}
	}
	if len(domain.WorkflowIDReusePolicies) != 4 {
		t.Fatalf("the domain has %d policies, this test knows 4", len(domain.WorkflowIDReusePolicies))
	}
}

// What Cadence refuses for a reason a caller can act on fails with the code
// of the platform for it, with the message of Cadence; any other failure
// carries no code, for the caller to give it the code of its call.
func TestTheFailuresOfCadenceHaveTheCodesOfThePlatform(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want cserrors.Code
	}{
		"a workflow that runs already": {failure(t, codes.AlreadyExists, "Workflow execution is already running. WorkflowId: order-7, RunId: r1.",
			&apiv1.WorkflowExecutionAlreadyStartedError{StartRequestId: "q", RunId: "r1"}), cserrors.CSAlreadyExists},
		"a domain Cadence does not have": {failure(t, codes.NotFound, "Domain nope does not exist.", &apiv1.EntityNotExistsError{}), cserrors.CSNotFound},
		"a run that completed":           {failure(t, codes.NotFound, "Workflow execution already completed.", &apiv1.WorkflowExecutionAlreadyCompletedError{}), cserrors.CSNotFound},
		"a query that failed":            {failure(t, codes.InvalidArgument, "no handler for q", &apiv1.QueryFailedError{}), cserrors.CSCadenceQueryFailed},
		"a request Cadence refuses":      {failure(t, codes.InvalidArgument, "Invalid CronSchedule."), cserrors.CSValidationFailed},
		"a frontend out of reach":        {failure(t, codes.Unavailable, "connection refused"), ""},
		"a frontend too busy":            {failure(t, codes.ResourceExhausted, "busy", &apiv1.ServiceBusyError{}), ""},
		"a frontend that failed":         {failure(t, codes.Internal, "boom"), ""},
		"a frontend that did not answer": {failure(t, codes.DeadlineExceeded, "late"), ""},
	} {
		t.Run(name, func(t *testing.T) {
			client := serveWorkflows(t, &fakeWorkflows{fail: tc.err})
			_, err := client.StartWorkflow(context.Background(), fullStart())
			if err == nil {
				t.Fatal("the start did not fail")
			}
			if got := codeOf(err); got != tc.want {
				t.Fatalf("code %q, want %q: %v", got, tc.want, err)
			}
			if tc.want != "" && err.Error() != string(tc.want)+": "+status.Convert(tc.err).Message() {
				t.Fatalf("the failure says %q, not the message of Cadence", err)
			}
		})
	}
}

// A signal, a signal with a start, a cancellation and a termination go to
// the frontend with what each names.
func TestSignalsCancellationsAndTerminationsGoToTheRunTheyName(t *testing.T) {
	f := &fakeWorkflows{runID: "run-2"}
	client := serveWorkflows(t, f)
	ctx := context.Background()
	ref := domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7", RunID: "run-1"}
	if err := client.SignalWorkflow(ctx, domain.WorkflowSignal{WorkflowRef: ref, SignalName: "paid", Input: json.RawMessage(`{"amount":7}`)}); err != nil {
		t.Fatal(err)
	}
	run, err := client.SignalWithStartWorkflow(ctx, domain.WorkflowSignalWithStart{WorkflowStart: fullStart(), SignalName: "paid", SignalInput: json.RawMessage(`1`)})
	if err != nil || run != (domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-2"}) {
		t.Fatalf("signal with start = %+v, %v", run, err)
	}
	if err := client.CancelWorkflow(ctx, domain.WorkflowCancel{WorkflowRef: ref, Cause: "customer left"}); err != nil {
		t.Fatal(err)
	}
	if err := client.TerminateWorkflow(ctx, domain.WorkflowTerminate{WorkflowRef: ref, Reason: "stuck", Details: json.RawMessage(`{"step":3}`)}); err != nil {
		t.Fatal(err)
	}
	sent := f.sent()
	execution := &apiv1.WorkflowExecution{WorkflowId: "order-7", RunId: "run-1"}
	signal := sent[0].(*apiv1.SignalWorkflowExecutionRequest)
	if signal.GetDomain() != "orders" || !proto.Equal(signal.GetWorkflowExecution(), execution) || signal.GetSignalName() != "paid" ||
		string(signal.GetSignalInput().GetData()) != `{"amount":7}` || signal.GetIdentity() != "sous-test" || signal.GetRequestId() == "" {
		t.Errorf("signal = %v", signal)
	}
	withStart := sent[1].(*apiv1.SignalWithStartWorkflowExecutionRequest)
	if withStart.GetSignalName() != "paid" || string(withStart.GetSignalInput().GetData()) != `1` ||
		withStart.GetStartRequest().GetWorkflowId() != "order-7" || withStart.GetStartRequest().GetCronSchedule() != "*/5 * * * *" ||
		withStart.GetStartRequest().GetRequestId() == "" {
		t.Errorf("signal with start = %v", withStart)
	}
	cancel := sent[2].(*apiv1.RequestCancelWorkflowExecutionRequest)
	if cancel.GetDomain() != "orders" || !proto.Equal(cancel.GetWorkflowExecution(), execution) || cancel.GetCause() != "customer left" ||
		cancel.GetIdentity() != "sous-test" || cancel.GetRequestId() == "" {
		t.Errorf("cancel = %v", cancel)
	}
	terminate := sent[3].(*apiv1.TerminateWorkflowExecutionRequest)
	if terminate.GetDomain() != "orders" || !proto.Equal(terminate.GetWorkflowExecution(), execution) || terminate.GetReason() != "stuck" ||
		string(terminate.GetDetails().GetData()) != `{"step":3}` || terminate.GetIdentity() != "sous-test" {
		t.Errorf("terminate = %v", terminate)
	}
}

// A cancellation that Cadence answers as asked already is no failure: the
// run has what the call asks for. One of a run that closed is not found.
func TestACancellationAskedAlreadyIsNoFailure(t *testing.T) {
	ref := domain.WorkflowCancel{WorkflowRef: domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7"}}
	asked := serveWorkflows(t, &fakeWorkflows{fail: failure(t, codes.AlreadyExists, "cancellation already requested for this workflow execution", &apiv1.CancellationAlreadyRequestedError{})})
	if err := asked.CancelWorkflow(context.Background(), ref); err != nil {
		t.Fatalf("a second cancellation failed: %v", err)
	}
	closed := serveWorkflows(t, &fakeWorkflows{fail: failure(t, codes.NotFound, "Workflow execution already completed.", &apiv1.EntityNotExistsError{})})
	if err := closed.CancelWorkflow(context.Background(), ref); codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("the cancellation of a closed run = %v, want %s", err, cserrors.CSNotFound)
	}
}

// A query goes with its type and its arguments, and answers the bytes the
// workflow answered. A query Cadence rejects fails as a failed query.
func TestAQueryAnswersWhatTheWorkflowAnswered(t *testing.T) {
	f := &fakeWorkflows{answer: &apiv1.QueryWorkflowResponse{QueryResult: &apiv1.Payload{Data: []byte(`{"state":"paid"}`)}}}
	client := serveWorkflows(t, f)
	answer, err := client.QueryWorkflow(context.Background(), domain.WorkflowQuery{
		WorkflowRef: domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7"}, QueryType: "state", Args: json.RawMessage(`["full"]`),
	})
	if err != nil || string(answer) != `{"state":"paid"}` {
		t.Fatalf("answer = %s, %v", answer, err)
	}
	req := f.sent()[0].(*apiv1.QueryWorkflowRequest)
	if req.GetDomain() != "orders" || req.GetWorkflowExecution().GetWorkflowId() != "order-7" || req.GetWorkflowExecution().GetRunId() != "" ||
		req.GetQuery().GetQueryType() != "state" || string(req.GetQuery().GetQueryArgs().GetData()) != `["full"]` {
		t.Fatalf("query = %v", req)
	}
	f.answer = &apiv1.QueryWorkflowResponse{QueryRejected: &apiv1.QueryRejected{CloseStatus: apiv1.WorkflowExecutionCloseStatus_WORKFLOW_EXECUTION_CLOSE_STATUS_FAILED}}
	if _, err := client.QueryWorkflow(context.Background(), domain.WorkflowQuery{WorkflowRef: domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7"}, QueryType: "state"}); codeOf(err) != cserrors.CSCadenceQueryFailed || !strings.Contains(err.Error(), "FAILED") {
		t.Fatalf("a rejected query = %v", err)
	}
}

// A description says whether the run is open, and how and when a closed one
// closed, with the memo the start kept as JSON values: a field another
// client wrote as text is a string.
func TestADescriptionSaysWhetherTheRunIsOpen(t *testing.T) {
	started := time.UnixMilli(1_798_000_000_123)
	open := &apiv1.DescribeWorkflowExecutionResponse{
		ExecutionConfiguration: &apiv1.WorkflowExecutionConfiguration{TaskList: &apiv1.TaskList{Name: "orders-tl"}},
		WorkflowExecutionInfo: &apiv1.WorkflowExecutionInfo{
			WorkflowExecution: &apiv1.WorkflowExecution{WorkflowId: "order-7", RunId: "run-1"},
			Type:              &apiv1.WorkflowType{Name: "OrderFlow"}, StartTime: timestamppb.New(started),
			Memo: &apiv1.Memo{Fields: map[string]*apiv1.Payload{"owner": {Data: []byte(`"shop"`)}, "note": {Data: []byte("plain text")}}},
		},
	}
	f := &fakeWorkflows{running: open}
	client := serveWorkflows(t, f)
	ref := domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7", RunID: "run-1"}
	got, err := client.DescribeWorkflow(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(got)
	const wantOpen = `{"workflowId":"order-7","runId":"run-1","workflowType":"OrderFlow","taskList":"orders-tl","status":"OPEN",` +
		`"closeStatus":null,"startTimeMs":1798000000123,"closeTimeMs":null,"memo":{"note":"plain text","owner":"shop"},"searchAttributes":{}}`
	if string(raw) != wantOpen {
		t.Fatalf("open run\n got %s\nwant %s", raw, wantOpen)
	}
	req := f.sent()[0].(*apiv1.DescribeWorkflowExecutionRequest)
	if req.GetDomain() != "orders" || req.GetWorkflowExecution().GetRunId() != "run-1" {
		t.Fatalf("describe = %v", req)
	}

	closedAt := started.Add(time.Minute)
	info := open.GetWorkflowExecutionInfo()
	info.TaskList = "orders-tl-2"
	info.CloseStatus = apiv1.WorkflowExecutionCloseStatus_WORKFLOW_EXECUTION_CLOSE_STATUS_TERMINATED
	info.CloseTime = timestamppb.New(closedAt)
	info.Memo = nil
	got, err = client.DescribeWorkflow(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.WorkflowClosed || got.CloseStatus == nil || *got.CloseStatus != domain.WorkflowTerminated ||
		got.CloseTimeMS == nil || *got.CloseTimeMS != closedAt.UnixMilli() || got.TaskList != "orders-tl-2" || len(got.Memo) != 0 || got.Memo == nil {
		t.Fatalf("closed run = %+v", got)
	}
}

// closing is the history of the close event of a run, as the frontend
// answers it.
func closing(attrs any) *apiv1.GetWorkflowExecutionHistoryResponse {
	ev := &apiv1.HistoryEvent{EventId: 9}
	switch a := attrs.(type) {
	case *apiv1.WorkflowExecutionCompletedEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: a}
	case *apiv1.WorkflowExecutionFailedEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: a}
	case *apiv1.WorkflowExecutionTimedOutEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_WorkflowExecutionTimedOutEventAttributes{WorkflowExecutionTimedOutEventAttributes: a}
	case *apiv1.WorkflowExecutionCanceledEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_WorkflowExecutionCanceledEventAttributes{WorkflowExecutionCanceledEventAttributes: a}
	case *apiv1.WorkflowExecutionTerminatedEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{WorkflowExecutionTerminatedEventAttributes: a}
	case *apiv1.WorkflowExecutionContinuedAsNewEventAttributes:
		ev.Attributes = &apiv1.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes{WorkflowExecutionContinuedAsNewEventAttributes: a}
	}
	return &apiv1.GetWorkflowExecutionHistoryResponse{History: &apiv1.History{Events: []*apiv1.HistoryEvent{ev}}}
}

// The result of a run is what it completed with; a run that closed without
// one fails the wait with CS_CADENCE_WORKFLOW_FAILED, saying how it closed
// and what it left.
func TestTheResultOfARunIsWhatItCompletedWith(t *testing.T) {
	for name, tc := range map[string]struct {
		close  any
		result string
		says   string
	}{
		"completed":            {&apiv1.WorkflowExecutionCompletedEventAttributes{Result: &apiv1.Payload{Data: []byte(`{"total":9}`)}}, `{"total":9}`, ""},
		"completed with none":  {&apiv1.WorkflowExecutionCompletedEventAttributes{}, "", ""},
		"failed":               {&apiv1.WorkflowExecutionFailedEventAttributes{Failure: &apiv1.Failure{Reason: "bad-order", Details: []byte(`{"sku":"a-1"}`)}}, "", `the run run-1 of workflow order-7 failed: bad-order: {"sku":"a-1"}`},
		"timed out":            {&apiv1.WorkflowExecutionTimedOutEventAttributes{TimeoutType: apiv1.TimeoutType_TIMEOUT_TYPE_START_TO_CLOSE}, "", "the run run-1 of workflow order-7 timed out: START_TO_CLOSE"},
		"canceled":             {&apiv1.WorkflowExecutionCanceledEventAttributes{Details: &apiv1.Payload{Data: []byte(`"customer left"`)}}, "", `the run run-1 of workflow order-7 was canceled: "customer left"`},
		"terminated":           {&apiv1.WorkflowExecutionTerminatedEventAttributes{Reason: "stuck", Details: &apiv1.Payload{Data: []byte(`{"step":3}`)}}, "", `the run run-1 of workflow order-7 was terminated: stuck: {"step":3}`},
		"terminated, no words": {&apiv1.WorkflowExecutionTerminatedEventAttributes{}, "", "the run run-1 of workflow order-7 was terminated"},
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeWorkflows{histories: map[string][]*apiv1.GetWorkflowExecutionHistoryResponse{"run-1": {closing(tc.close)}}}
			client := serveWorkflows(t, f)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			result, err := client.WorkflowResult(ctx, domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7", RunID: "run-1"})
			if tc.says == "" {
				if err != nil || string(result) != tc.result {
					t.Fatalf("result = %q, %v; want %q", result, err, tc.result)
				}
				if tc.result == "" && result != nil {
					t.Fatalf("a run that completed with nothing answered %q", result)
				}
			} else if codeOf(err) != cserrors.CSCadenceWorkflowFailed || err.Error() != string(cserrors.CSCadenceWorkflowFailed)+": "+tc.says {
				t.Fatalf("err = %v, want %s: %s", err, cserrors.CSCadenceWorkflowFailed, tc.says)
			}
			req := f.sent()[0].(*apiv1.GetWorkflowExecutionHistoryRequest)
			if req.GetDomain() != "orders" || req.GetWorkflowExecution().GetRunId() != "run-1" ||
				req.GetHistoryEventFilterType() != apiv1.EventFilterType_EVENT_FILTER_TYPE_CLOSE_EVENT || !req.GetWaitForNewEvent() {
				t.Fatalf("the read of the close event = %v", req)
			}
		})
	}
}

// A run that continued as new is followed to the run it started, whose
// result is the result.
func TestTheResultFollowsARunThatContinuedAsNew(t *testing.T) {
	f := &fakeWorkflows{histories: map[string][]*apiv1.GetWorkflowExecutionHistoryResponse{
		"run-1": {closing(&apiv1.WorkflowExecutionContinuedAsNewEventAttributes{NewExecutionRunId: "run-2"})},
		"run-2": {closing(&apiv1.WorkflowExecutionCompletedEventAttributes{Result: &apiv1.Payload{Data: []byte(`"done"`)}})},
	}}
	client := serveWorkflows(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := client.WorkflowResult(ctx, domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7", RunID: "run-1"})
	if err != nil || string(result) != `"done"` {
		t.Fatalf("result = %q, %v", result, err)
	}
	if second := f.sent()[1].(*apiv1.GetWorkflowExecutionHistoryRequest); second.GetWorkflowExecution().GetRunId() != "run-2" || second.GetWorkflowExecution().GetWorkflowId() != "order-7" {
		t.Fatalf("the second read = %v", second)
	}
}

// While enough time is left, the wait long-polls the close event and goes on
// from the token of the last poll; with less, it reads the run every quarter
// of a second, without a token. A run still open when the wait ends fails it
// with CS_RUNTIME_TIMEOUT, which says so.
func TestAWaitForAResultLongPollsThenReadsUntilItEnds(t *testing.T) {
	f := &fakeWorkflows{histories: map[string][]*apiv1.GetWorkflowExecutionHistoryResponse{
		"run-1": {{NextPageToken: []byte("t1")}, {NextPageToken: []byte("t2")}},
	}}
	client := serveWorkflows(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), minLongPoll+time.Second)
	defer cancel()
	start := time.Now()
	_, err := client.WorkflowResult(ctx, domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7", RunID: "run-1"})
	if codeOf(err) != cserrors.CSRuntimeTimeout || !strings.Contains(err.Error(), "the run run-1 of workflow order-7 is still open") {
		t.Fatalf("err = %v, want %s", err, cserrors.CSRuntimeTimeout)
	}
	if waited := time.Since(start); waited < minLongPoll || waited > minLongPoll+5*time.Second {
		t.Fatalf("the wait took %v", waited)
	}
	sent := f.sent()
	first, second := sent[0].(*apiv1.GetWorkflowExecutionHistoryRequest), sent[1].(*apiv1.GetWorkflowExecutionHistoryRequest)
	if !first.GetWaitForNewEvent() || len(first.GetNextPageToken()) != 0 || !second.GetWaitForNewEvent() || string(second.GetNextPageToken()) != "t1" {
		t.Fatalf("the first polls were %v and %v", first, second)
	}
	last := sent[len(sent)-1].(*apiv1.GetWorkflowExecutionHistoryRequest)
	if last.GetWaitForNewEvent() || len(last.GetNextPageToken()) != 0 {
		t.Fatalf("the last read, with less than %v left, was %v", minLongPoll, last)
	}
}

// A read of the result that Cadence refuses fails with the code of the
// refusal, as every call does.
func TestAResultOfARunCadenceDoesNotHaveIsNotFound(t *testing.T) {
	client := serveWorkflows(t, &fakeWorkflows{fail: failure(t, codes.NotFound, "Workflow execution not found.", &apiv1.EntityNotExistsError{})})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := client.WorkflowResult(ctx, domain.WorkflowRef{Domain: "orders", WorkflowID: "nope"}); codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("err = %v, want %s", err, cserrors.CSNotFound)
	}
}
