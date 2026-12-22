package invocation

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// StartActivation writes a queued record where there is none, as the
// storage does.
func (s *memStore) StartActivation(_ context.Context, rec domain.Activation, _ time.Duration) (bool, error) {
	if s.writeDown != nil {
		return false, s.writeDown
	}
	if s.activations == nil {
		s.activations = map[string]domain.Activation{}
	}
	if _, exists := s.activations[rec.ActivationID]; exists && rec.Status == domain.ActivationQueued {
		return false, nil
	}
	s.activations[rec.ActivationID] = rec
	return true, nil
}

// GetActivation reads the record StartActivation wrote.
func (s *memStore) GetActivation(_ context.Context, _, id string) (domain.Activation, error) {
	rec, ok := s.activations[id]
	if !ok {
		return domain.Activation{}, domain.NotFound("activation")
	}
	return rec, nil
}

// queueOf is a queue that says what it holds when an invocation arrives.
type queueOf struct {
	store  *memStore
	queued []domain.InvocationRequest
	// recorded is the status of each activation when its invocation arrived.
	recorded []string
	down     error
}

func (q *queueOf) PublishInvocation(_ context.Context, req domain.InvocationRequest) error {
	q.recorded = append(q.recorded, q.store.activations[req.ActivationID].Status)
	if q.down != nil {
		return q.down
	}
	q.queued = append(q.queued, req)
	return nil
}

func enqueueing(t *testing.T) (*Calls, *memStore, *queueOf, domain.InvocationRequest) {
	t.Helper()
	store := newMemStore("code")
	queue := &queueOf{store: store}
	calls := NewCalls(store, &invoked{}, queue, func() string { return "id-1" }, WithClock(func() time.Time { return time.UnixMilli(4000) }), WithActivationTTL(time.Hour))
	target, err := calls.Resolve(context.Background(), "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	req := calls.Request(Call{
		Target: target, Principal: domain.Principal{Sub: "ana"},
		Trigger: domain.Trigger{Type: "api", Source: map[string]any{"mode": domain.InvokeModeAsync}}, Deadline: time.UnixMilli(9000),
	})
	return calls, store, queue, req
}

// The activation of queued work is on record, as queued, before the work is
// on the queue: the caller can read it as soon as it is answered.
func TestEnqueueRecordsTheActivationAsQueuedFirst(t *testing.T) {
	calls, store, queue, req := enqueueing(t)
	if err := calls.Enqueue(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if len(queue.queued) != 1 || len(queue.recorded) != 1 || queue.recorded[0] != domain.ActivationQueued {
		t.Fatalf("on the queue %d, the record said %v when it arrived", len(queue.queued), queue.recorded)
	}
	rec := store.activations[req.ActivationID]
	if rec.Status != domain.ActivationQueued || rec.StartMS != 4000 || rec.Tenant != "acme" || rec.Function != "pay" ||
		rec.Ref != req.Ref || rec.RequestID != req.RequestID || rec.ResolvedVersion != 3 || rec.Trigger.Type != "api" || rec.Finished() {
		t.Fatalf("the queued record = %+v", rec)
	}
}

// A record that cannot be written leaves nothing on the queue, and an
// activation already on record is not queued a second time.
func TestEnqueueQueuesNothingWithoutANewRecord(t *testing.T) {
	calls, store, queue, req := enqueueing(t)
	store.writeDown = cserrors.New(cserrors.CSStorageUnavailable, "down")
	if err := calls.Enqueue(context.Background(), req); codeOf(err) != cserrors.CSStorageUnavailable || len(queue.recorded) != 0 {
		t.Fatalf("Enqueue with the storage down: %v, %d on the queue", err, len(queue.recorded))
	}
	store.writeDown = nil
	if err := calls.Enqueue(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	// The same activation again while it is still queued, as the retry of a
	// call whose queue refused it, is queued again; the invoker runs it once.
	if err := calls.Enqueue(context.Background(), req); err != nil || len(queue.queued) != 2 {
		t.Fatalf("the same activation again while queued: %v, %d on the queue", err, len(queue.queued))
	}
	running := store.activations[req.ActivationID]
	running.Status = "running"
	store.activations[req.ActivationID] = running
	if err := calls.Enqueue(context.Background(), req); err != nil || len(queue.queued) != 2 {
		t.Fatalf("the same activation once it runs: %v, %d on the queue", err, len(queue.queued))
	}
}

// A queue that refuses the work is the caller's answer.
func TestEnqueueReportsAQueueThatRefuses(t *testing.T) {
	calls, _, queue, req := enqueueing(t)
	queue.down = cserrors.New(cserrors.CSCodeQUnavailable, "down")
	if err := calls.Enqueue(context.Background(), req); !errors.Is(err, queue.down) {
		t.Fatalf("Enqueue with the queue down: %v", err)
	}
}

// A call that does not wait reads what it names, checks that the function is
// live, and writes the queued record: one write more than before the record
// existed, and no other.
func TestTheStorageRoundTripsOfAnAsynchronousCall(t *testing.T) {
	store := testutil.NewCountingPersistence(&testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{Version: 1, SHA256: "abc", Config: domain.VersionConfig{TimeoutMS: 1000}}, nil
		},
	})
	calls := NewCalls(store, &invoked{}, &testutil.FakeMessaging{}, func() string { return "id" })
	target, err := calls.Resolve(context.Background(), "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	req := calls.Request(Call{Target: target, Trigger: domain.Trigger{Type: "api", Source: map[string]any{"mode": domain.InvokeModeAsync}}})
	if err := calls.Enqueue(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"ResolveVersion": 1, "GetVersion": 1, "GetFunction": 1, "StartActivation": 1}
	if got := store.Calls(); !maps.Equal(got, want) {
		t.Fatalf("the call went to the storage %v, want %v", got, want)
	}
}

// The activation of a call that waits and names none is made for it: the
// request says so, and nothing that goes on a queue or through another
// process carries that. An activation the caller named, by an
// Idempotency-Key, may be on record already.
func TestARequestSaysWhenItsActivationIsNew(t *testing.T) {
	calls := NewCalls(newMemStore("code"), &invoked{}, &queueOf{}, func() string { return "id-1" })
	waits := domain.Trigger{Type: "http", Source: map[string]any{}}
	queued := domain.Trigger{Type: "api", Source: map[string]any{"mode": domain.InvokeModeAsync}}
	for name, tc := range map[string]struct {
		call Call
		want bool
	}{
		"a call that waits":                     {Call{Trigger: waits}, true},
		"a call that waits with its activation": {Call{Trigger: waits, ActivationID: "keyed"}, false},
		"a call that is queued":                 {Call{Trigger: queued}, false},
	} {
		req := calls.Request(tc.call)
		if req.NewActivation != tc.want {
			t.Errorf("%s: NewActivation = %v, want %v", name, req.NewActivation, tc.want)
		}
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		var sent domain.InvocationRequest
		if err := json.Unmarshal(raw, &sent); err != nil || sent.NewActivation {
			t.Errorf("%s: the request as another process reads it: %+v, %v", name, sent, err)
		}
	}
}

// Calls read as the reading they were given says: what they resolved once is
// kept for the calls that follow.
func TestCallsReadAsTheyAreTold(t *testing.T) {
	store := newMemStore("code")
	calls := NewCalls(store, &invoked{}, &queueOf{store: store}, func() string { return "id" }, WithReading(Reading{Caches: keeping()}))
	for range 2 {
		if _, err := calls.Resolve(context.Background(), "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"}); err != nil {
			t.Fatal(err)
		}
	}
	if want := map[string]int{"GetFunction": 1, "ResolveVersion": 1, "GetVersion": 1}; !maps.Equal(store.reads, want) {
		t.Fatalf("two calls read %v, want %v", store.reads, want)
	}
}
