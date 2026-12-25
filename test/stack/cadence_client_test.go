//go:build stack && cadence

package stack

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// testDomain is the Cadence domain the tests run in. make cadence-up
// registers it; the tests register it too when it is missing.
const testDomain = "sous-test"

// cadenceTest is a client of the Cadence of make cadence-up, over the same
// gRPC API Sous speaks. It starts workflows, decides for the workflows of the
// tests that are not Sous workflows, and reads their histories.
type cadenceTest struct {
	t        *testing.T
	worker   apiv1.WorkerAPIClient
	workflow apiv1.WorkflowAPIClient
	domains  apiv1.DomainAPIClient
}

// withCadence runs the installation with the cadence role, against the
// Cadence of make cadence-up. The poller serves its probes on a port of its
// own, as the other roles of the installation do, so that installations of
// tests do not meet on the port of the example.
func withCadence(in *installation, config string) string {
	in.roles = []string{"control,gateway,invoker,cadence"}
	in.env = append(in.env, "CS_CADENCE_ADDR="+stackEnv(in.t, "SOUS_CADENCE_ADDR"))
	const example = "addr: :8084\n"
	if !strings.Contains(config, example) {
		in.t.Fatal("the configuration has no address for the Cadence poller")
	}
	addr := freeAddr(in.t)
	in.ready = append(in.ready, "http://"+addr+"/readyz")
	return strings.Replace(config, example, "addr: "+addr+"\n", 1)
}

func newCadenceTest(t *testing.T) *cadenceTest {
	t.Helper()
	conn, err := grpc.NewClient(stackEnv(t, "SOUS_CADENCE_ADDR"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			ctx = metadata.AppendToOutgoingContext(ctx, "rpc-service", "cadence-frontend", "rpc-caller", "sous-test", "rpc-encoding", "proto")
			return invoker(ctx, method, req, reply, cc, opts...)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	c := &cadenceTest{t: t, worker: apiv1.NewWorkerAPIClient(conn), workflow: apiv1.NewWorkflowAPIClient(conn), domains: apiv1.NewDomainAPIClient(conn)}
	c.ensureDomain()
	return c
}

// call runs fn with a deadline, which the frontend requires of every call.
func call[T any](timeout time.Duration, fn func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return fn(ctx)
}

func (c *cadenceTest) eventually(what string, limit time.Duration, check func() error) {
	c.t.Helper()
	deadline := time.Now().Add(limit)
	for {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("not %s after %v: %v", what, limit, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// ensureDomain registers the test domain unless it is there.
func (c *cadenceTest) ensureDomain() {
	c.t.Helper()
	c.eventually("the domain "+testDomain+" is there", 2*time.Minute, func() error {
		_, err := call(10*time.Second, func(ctx context.Context) (*apiv1.DescribeDomainResponse, error) {
			return c.domains.DescribeDomain(ctx, &apiv1.DescribeDomainRequest{DescribeBy: &apiv1.DescribeDomainRequest_Name{Name: testDomain}})
		})
		if status.Code(err) == codes.NotFound {
			_, err = call(10*time.Second, func(ctx context.Context) (*apiv1.RegisterDomainResponse, error) {
				return c.domains.RegisterDomain(ctx, &apiv1.RegisterDomainRequest{
					Name: testDomain, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
				})
			})
		}
		return err
	})
}

// unique is a name no other run of the tests has.
func unique(prefix string) string {
	return prefix + "-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
}

// start starts a workflow of type workflowType on tasklist, with input as
// JSON. A domain the frontend does not know yet is retried: it learns of new
// domains every few seconds.
func (c *cadenceTest) start(workflowType, tasklist string, input any) *apiv1.WorkflowExecution {
	c.t.Helper()
	raw, err := json.Marshal(input)
	if err != nil {
		c.t.Fatal(err)
	}
	run := &apiv1.WorkflowExecution{WorkflowId: unique(workflowType)}
	requestID := uuid.NewString()
	c.eventually("the workflow "+workflowType+" started", time.Minute, func() error {
		resp, err := call(10*time.Second, func(ctx context.Context) (*apiv1.StartWorkflowExecutionResponse, error) {
			return c.workflow.StartWorkflowExecution(ctx, &apiv1.StartWorkflowExecutionRequest{
				Domain: testDomain, WorkflowId: run.WorkflowId, WorkflowType: &apiv1.WorkflowType{Name: workflowType},
				TaskList: &apiv1.TaskList{Name: tasklist}, Input: &apiv1.Payload{Data: raw},
				ExecutionStartToCloseTimeout: durationpb.New(5 * time.Minute), TaskStartToCloseTimeout: durationpb.New(10 * time.Second),
				Identity: "sous-test", RequestId: requestID,
			})
		})
		if err == nil {
			run.RunId = resp.GetRunId()
		}
		return err
	})
	return run
}

// decide takes the next decision task of tasklist and answers it with what
// decide returns for the history of its run.
func (c *cadenceTest) decide(tasklist string, decide func(events []*apiv1.HistoryEvent) []*apiv1.Decision) {
	c.t.Helper()
	var task *apiv1.PollForDecisionTaskResponse
	c.eventually("a decision task on "+tasklist, 3*time.Minute, func() error {
		resp, err := call(70*time.Second, func(ctx context.Context) (*apiv1.PollForDecisionTaskResponse, error) {
			return c.worker.PollForDecisionTask(ctx, &apiv1.PollForDecisionTaskRequest{Domain: testDomain, TaskList: &apiv1.TaskList{Name: tasklist}, Identity: "sous-test"})
		})
		if err != nil {
			return err
		}
		if len(resp.GetTaskToken()) == 0 {
			return fmt.Errorf("the long poll ended empty")
		}
		task = resp
		return nil
	})
	decisions := decide(c.history(task.GetWorkflowExecution()))
	if _, err := call(10*time.Second, func(ctx context.Context) (*apiv1.RespondDecisionTaskCompletedResponse, error) {
		return c.worker.RespondDecisionTaskCompleted(ctx, &apiv1.RespondDecisionTaskCompletedRequest{TaskToken: task.GetTaskToken(), Decisions: decisions, Identity: "sous-test"})
	}); err != nil {
		c.t.Fatalf("answer the decision task: %v", err)
	}
}

// history reads every event of a run.
func (c *cadenceTest) history(run *apiv1.WorkflowExecution) []*apiv1.HistoryEvent {
	c.t.Helper()
	var events []*apiv1.HistoryEvent
	var token []byte
	for {
		resp, err := call(10*time.Second, func(ctx context.Context) (*apiv1.GetWorkflowExecutionHistoryResponse, error) {
			return c.workflow.GetWorkflowExecutionHistory(ctx, &apiv1.GetWorkflowExecutionHistoryRequest{Domain: testDomain, WorkflowExecution: run, NextPageToken: token})
		})
		if err != nil {
			c.t.Fatalf("read the history of %s: %v", run.GetWorkflowId(), err)
		}
		events = append(events, resp.GetHistory().GetEvents()...)
		if token = resp.GetNextPageToken(); len(token) == 0 {
			return events
		}
	}
}

// awaitHistory waits until the history of a run has an event that matches,
// and returns the history.
func (c *cadenceTest) awaitHistory(run *apiv1.WorkflowExecution, what string, match func(*apiv1.HistoryEvent) bool) []*apiv1.HistoryEvent {
	c.t.Helper()
	var events []*apiv1.HistoryEvent
	c.eventually(what, 3*time.Minute, func() error {
		events = c.history(run)
		for _, ev := range events {
			if match(ev) {
				return nil
			}
		}
		return fmt.Errorf("%d events, the last %s", len(events), eventName(events[len(events)-1]))
	})
	return events
}

// awaitClosed waits until a run is closed and returns its history.
func (c *cadenceTest) awaitClosed(run *apiv1.WorkflowExecution) []*apiv1.HistoryEvent {
	c.t.Helper()
	return c.awaitHistory(run, "closed", func(ev *apiv1.HistoryEvent) bool {
		switch ev.GetAttributes().(type) {
		case *apiv1.HistoryEvent_WorkflowExecutionCompletedEventAttributes, *apiv1.HistoryEvent_WorkflowExecutionFailedEventAttributes,
			*apiv1.HistoryEvent_WorkflowExecutionTimedOutEventAttributes, *apiv1.HistoryEvent_WorkflowExecutionTerminatedEventAttributes:
			return true
		}
		return false
	})
}

func eventName(ev *apiv1.HistoryEvent) string {
	name := fmt.Sprintf("%T", ev.GetAttributes())
	return strings.TrimSuffix(name[strings.LastIndex(name, "_")+1:], "EventAttributes")
}

// activityOptions are the timeouts and retry policy an activity of a test is
// scheduled with.
type activityOptions struct {
	startToClose time.Duration
	heartbeat    time.Duration
	retry        *apiv1.RetryPolicy
}

func scheduleActivity(id, activityType, tasklist string, input any, opts activityOptions) *apiv1.Decision {
	raw, _ := json.Marshal(input)
	if opts.startToClose == 0 {
		opts.startToClose = 30 * time.Second
	}
	attrs := &apiv1.ScheduleActivityTaskDecisionAttributes{
		ActivityId: id, ActivityType: &apiv1.ActivityType{Name: activityType}, TaskList: &apiv1.TaskList{Name: tasklist},
		Input: &apiv1.Payload{Data: raw}, ScheduleToStartTimeout: durationpb.New(time.Minute), StartToCloseTimeout: durationpb.New(opts.startToClose),
		RetryPolicy: opts.retry,
	}
	if opts.heartbeat > 0 {
		attrs.HeartbeatTimeout = durationpb.New(opts.heartbeat)
	}
	if opts.retry != nil {
		attrs.ScheduleToCloseTimeout = durationpb.New(3 * time.Minute)
	}
	return &apiv1.Decision{Attributes: &apiv1.Decision_ScheduleActivityTaskDecisionAttributes{ScheduleActivityTaskDecisionAttributes: attrs}}
}

func cancelActivity(id string) *apiv1.Decision {
	return &apiv1.Decision{Attributes: &apiv1.Decision_RequestCancelActivityTaskDecisionAttributes{
		RequestCancelActivityTaskDecisionAttributes: &apiv1.RequestCancelActivityTaskDecisionAttributes{ActivityId: id},
	}}
}

func completeWorkflow() *apiv1.Decision {
	return &apiv1.Decision{Attributes: &apiv1.Decision_CompleteWorkflowExecutionDecisionAttributes{
		CompleteWorkflowExecutionDecisionAttributes: &apiv1.CompleteWorkflowExecutionDecisionAttributes{},
	}}
}

// outcome is how an activity of a run ended: the name of the event that
// closed it, and that event.
type outcome struct {
	name  string
	event *apiv1.HistoryEvent
}

// outcomes are the activities of a history that ended, by activity ID.
func outcomes(events []*apiv1.HistoryEvent) map[string]outcome {
	ids := map[int64]string{}
	out := map[string]outcome{}
	for _, ev := range events {
		var scheduled int64
		switch a := ev.GetAttributes().(type) {
		case *apiv1.HistoryEvent_ActivityTaskScheduledEventAttributes:
			ids[ev.GetEventId()] = a.ActivityTaskScheduledEventAttributes.GetActivityId()
			continue
		case *apiv1.HistoryEvent_ActivityTaskCompletedEventAttributes:
			scheduled = a.ActivityTaskCompletedEventAttributes.GetScheduledEventId()
		case *apiv1.HistoryEvent_ActivityTaskFailedEventAttributes:
			scheduled = a.ActivityTaskFailedEventAttributes.GetScheduledEventId()
		case *apiv1.HistoryEvent_ActivityTaskTimedOutEventAttributes:
			scheduled = a.ActivityTaskTimedOutEventAttributes.GetScheduledEventId()
		case *apiv1.HistoryEvent_ActivityTaskCanceledEventAttributes:
			scheduled = a.ActivityTaskCanceledEventAttributes.GetScheduledEventId()
		default:
			continue
		}
		out[ids[scheduled]] = outcome{name: eventName(ev), event: ev}
	}
	return out
}

// response decodes the result of a completed activity: the function's
// response, in JSON.
func response(t *testing.T, ev *apiv1.HistoryEvent) (status int, body string) {
	t.Helper()
	var r struct {
		StatusCode int    `json:"statusCode"`
		Body       string `json:"body"`
	}
	raw := ev.GetActivityTaskCompletedEventAttributes().GetResult().GetData()
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatalf("the result %q is not a function's response: %v", raw, err)
	}
	return r.StatusCode, r.Body
}

// publishCadence creates a function and publishes it as one that the poller
// may run (its invoke_cadence_roles names role:cadence), as an activity or,
// with kind "workflow", as a workflow.
func (in *installation) publishCadence(name, source, kind string, timeoutMS int) {
	in.t.Helper()
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	cadence := ""
	if kind != "" {
		cadence = fmt.Sprintf(`,"cadence":{"kind":%q}`, kind)
	}
	manifest := fmt.Sprintf(`{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":%d,"memoryMb":64,"maxConcurrency":4},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}}%s}`, timeoutMS, cadence)
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"function.js": encode(source), "manifest.json": encode(manifest)},
	}, &draft)
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": "prod",
		"config": map[string]any{"timeout_ms": timeoutMS, "max_concurrency": 4, "authz": map[string]any{
			"invoke_cadence_roles": []string{"role:cadence"},
		}},
	}, nil)
}

// bind creates a worker binding of the test domain: the task list's types
// of kind ("activity" or "workflow"), each run by the function it maps to.
func (in *installation) bind(name, tasklist, kind string, functions map[string]string) {
	in.t.Helper()
	refs := map[string]any{}
	for taskType, function := range functions {
		refs[taskType] = map[string]any{"function": function, "alias": "prod"}
	}
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/cadence/workers", map[string]any{
		"name": name, "domain": testDomain, "tasklist": tasklist, "worker_id": name, "kind": kind,
		"activity_map": refs, "pollers": map[string]any{"activity": 2},
	}, nil)
	in.t.Cleanup(func() {
		in.request(http.MethodDelete, in.control+"/v1/tenants/"+in.tenant+"/namespaces/default/cadence/workers/"+name, nil, nil)
	})
}

// errNotYet is what a check that waits for something answers until it came.
var errNotYet = errors.New("not yet")

// terminate ends a run the test leaves open.
func (c *cadenceTest) terminate(run *apiv1.WorkflowExecution) {
	_, _ = call(10*time.Second, func(ctx context.Context) (*apiv1.TerminateWorkflowExecutionResponse, error) {
		return c.workflow.TerminateWorkflowExecution(ctx, &apiv1.TerminateWorkflowExecutionRequest{Domain: testDomain, WorkflowExecution: run, Reason: "test done"})
	})
}

// signal sends a signal to a run, with input as JSON.
func (c *cadenceTest) signal(run *apiv1.WorkflowExecution, name string, input any) {
	c.t.Helper()
	raw, _ := json.Marshal(input)
	if _, err := call(10*time.Second, func(ctx context.Context) (*apiv1.SignalWorkflowExecutionResponse, error) {
		return c.workflow.SignalWorkflowExecution(ctx, &apiv1.SignalWorkflowExecutionRequest{
			Domain: testDomain, WorkflowExecution: run, SignalName: name, SignalInput: &apiv1.Payload{Data: raw},
			Identity: "sous-test", RequestId: uuid.NewString(),
		})
	}); err != nil {
		c.t.Fatalf("signal %s: %v", name, err)
	}
}
