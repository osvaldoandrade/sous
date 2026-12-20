package invocation

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// The same activation twice at once runs once; the second shares the
// outcome, and nothing stays listed.
func TestFlightsRunAnActivationOnce(t *testing.T) {
	var f Flights
	started, finish := make(chan struct{}), make(chan struct{})
	runs := 0
	run := func() (domain.InvocationResult, bool, error) {
		runs++
		close(started)
		<-finish
		return domain.InvocationResult{Status: "success"}, true, nil
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if _, ran, err := f.Do(context.Background(), "t", "a1", run); !ran || err != nil {
			t.Errorf("the first run: ran %v, %v", ran, err)
		}
	}()
	<-started
	if f.Running() != 1 {
		t.Fatalf("%d running", f.Running())
	}
	shared := make(chan domain.InvocationResult, 1)
	go func() {
		result, ran, _ := f.Do(context.Background(), "t", "a1", run)
		if ran {
			t.Error("the second ran")
		}
		shared <- result
	}()
	time.Sleep(20 * time.Millisecond)
	close(finish)
	wg.Wait()
	if result := <-shared; result.Status != "success" || runs != 1 || f.Running() != 0 {
		t.Fatalf("shared %+v after %d runs, %d running", result, runs, f.Running())
	}
}

func TestTheOutputOfARunIsShapedForItsRecordAndItsCaller(t *testing.T) {
	req := domain.InvocationRequest{ActivationID: "a1", RequestID: "r1", Tenant: "t", Namespace: "n", Ref: domain.Ref{Function: "f", Version: 2}, Trigger: domain.Trigger{Type: "api"}}
	running := Running(req, 100)
	if running.Status != "running" || running.ResolvedVersion != 2 || running.StartMS != 100 {
		t.Fatalf("running = %+v", running)
	}
	out := Output{Status: "success", DurationMS: 7, Result: &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{"a": "b"}}, Logs: []string{"l1"}, Truncated: true}
	marked := out.Marked()
	if marked.Result.Headers["X-CS-Truncated"] != "response" || marked.Result.Headers["a"] != "b" || out.Result.Headers["X-CS-Truncated"] != "" {
		t.Fatalf("marked %+v, original %+v", marked.Result, out.Result)
	}
	final, logs := Finished(running, marked, Keep{Full: true, Logs: true, Reason: "always"}, 200)
	if final.Status != "success" || final.EndMS != 200 || final.Result == nil || !final.ResultTruncated || final.SamplingDecision != "always" ||
		len(logs) != 2 || logs[1] != "[warn] "+string(cserrors.CSLogLimitExceeded) {
		t.Fatalf("final %+v, logs %q", final, logs)
	}
	skeleton, none := Finished(running, marked, Keep{Reason: "tail"}, 200)
	if skeleton.Result != nil || skeleton.Error != nil || none != nil {
		t.Fatalf("a skeleton keeps %+v and %q", skeleton, none)
	}
	if answer := Answer(req, marked); answer.ActivationID != "a1" || answer.RequestID != "r1" || answer.DurationMS != 7 || answer.Result != marked.Result {
		t.Fatalf("answer = %+v", answer)
	}
	if stored := Stored(domain.InvocationRequest{RequestID: "r2"}, final); stored.ActivationID != "a1" || stored.RequestID != "r2" || stored.Status != "success" {
		t.Fatalf("stored = %+v", stored)
	}
	if err := Validate(domain.InvocationRequest{}); codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("an invocation that names nothing: %v", err)
	}
}

type activations map[string]domain.Activation

func (a activations) GetActivation(_ context.Context, _, id string) (domain.Activation, error) {
	rec, ok := a[id]
	if !ok {
		return domain.Activation{}, domain.NotFound("activation")
	}
	return rec, nil
}

func TestTheLineageOfAnActivation(t *testing.T) {
	store := activations{"p1": {ActivationID: "p1", RootActivationID: "r0"}, "p2": {ActivationID: "p2"}}
	for parent, root := range map[string]string{"": "self", "p1": "r0", "p2": "p2", "gone": "gone"} {
		rec := domain.Activation{ActivationID: "self", Trigger: domain.Trigger{Source: map[string]any{"parent_activation_id": " " + parent + " "}}}
		Lineage(context.Background(), store, &rec)
		if rec.RootActivationID != root || rec.ParentActivationID != parent {
			t.Errorf("parent %q: root %q, parent %q", parent, rec.RootActivationID, rec.ParentActivationID)
		}
	}
}

type writes struct {
	calls     []string
	completed bool
}

func (w *writes) StartActivation(context.Context, domain.Activation, time.Duration) (bool, error) {
	w.calls = append(w.calls, "start")
	return true, nil
}

func (w *writes) CompleteActivation(context.Context, domain.Activation, time.Duration) (bool, error) {
	w.calls = append(w.calls, "complete")
	return w.completed, nil
}

func (w *writes) RecordActivation(context.Context, domain.Activation, []string, time.Duration) error {
	w.calls = append(w.calls, "record")
	return nil
}

func (w *writes) SaveActivationLogs(context.Context, domain.Activation, []string, time.Duration) error {
	w.calls = append(w.calls, "logs")
	return nil
}

// An activation that was not started is recorded in one write; one that was
// is completed, unless another run completed it first.
func TestTheDurableRecorder(t *testing.T) {
	w := &writes{completed: true}
	r := NewDurableRecorder(w)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// The caller is gone: the record is written all the same.
	if err := r.Finish(ctx, Record{}); err != nil {
		t.Fatal(err)
	}
	if err := r.Finish(context.Background(), Record{Started: true}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(w.calls, ",") != "record,complete,logs" {
		t.Fatalf("writes: %v", w.calls)
	}
	w.completed = false
	if err := r.Finish(context.Background(), Record{Started: true}); codeOf(err) != cserrors.CSStorageCASFailed {
		t.Fatalf("an activation completed by another run: %v", err)
	}
}

type invoked struct {
	target    Target
	hasTarget bool
	queued    []domain.InvocationRequest
}

func (i *invoked) Invoke(ctx context.Context, _ domain.InvocationRequest) (domain.InvocationResult, error) {
	i.target, i.hasTarget = targetFrom(ctx)
	return domain.InvocationResult{Status: "success"}, nil
}

func (i *invoked) PublishInvocation(_ context.Context, req domain.InvocationRequest) error {
	i.queued = append(i.queued, req)
	return nil
}

func TestCallsOfAFunction(t *testing.T) {
	if RefOf("f", "7") != (domain.Ref{Function: "f", Version: 7}) || RefOf("f", "prod") != (domain.Ref{Function: "f", Alias: "prod"}) || RefOf("f", "0") != (domain.Ref{Function: "f", Alias: "0"}) {
		t.Fatal("RefOf")
	}
	for raw, want := range map[string]string{"ASYNC": domain.InvokeModeAsync, "": domain.InvokeModeSync, "Sync": domain.InvokeModeSync} {
		if mode, err := ParseMode(raw); err != nil || mode != want {
			t.Fatalf("ParseMode(%q) = %q, %v", raw, mode, err)
		}
	}
	if _, err := ParseMode("later"); codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("an unknown mode: %v", err)
	}
	store := newMemStore("code")
	runner := &invoked{}
	n := 0
	calls := NewCalls(store, runner, runner, func() string { n++; return "id-" + strings.Repeat("x", n) })
	target, err := calls.Resolve(context.Background(), "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"})
	if err != nil || store.reads["GetFunction"] != 0 {
		t.Fatalf("Resolve = %v; reads %v", err, store.reads)
	}
	deadline := target.Deadline(time.UnixMilli(1000))
	req := calls.Request(Call{Target: target, Trigger: domain.Trigger{Type: "http"}, Deadline: deadline})
	if req.ActivationID != "id-x" || req.RequestID != "req_idxx" || req.Ref != (domain.Ref{Function: "pay", Alias: "prod", Version: 3}) || req.DeadlineMS != 2500 {
		t.Fatalf("request = %+v", req)
	}
	if keyed := calls.Request(Call{Target: target, ActivationID: "given"}); keyed.ActivationID != "given" {
		t.Fatalf("a call with its activation: %+v", keyed)
	}
	if _, err := calls.Run(context.Background(), target, req); err != nil || !runner.hasTarget || runner.target.Version.SHA256 != target.Version.SHA256 {
		t.Fatalf("Run: %v; the invoker got the target: %v", err, runner.hasTarget)
	}
	if err := calls.Enqueue(context.Background(), req); err != nil || len(runner.queued) != 1 {
		t.Fatalf("Enqueue: %v", err)
	}
	store.deleted = true
	if err := calls.Enqueue(context.Background(), req); !errors.Is(err, domain.ErrNotFound) || len(runner.queued) != 1 {
		t.Fatalf("Enqueue of a deleted function: %v", err)
	}
}
