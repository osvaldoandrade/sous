package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/activations"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// localInvoker is an invoker in the process of the control plane, which
// tells it of the activations it finished.
type localInvoker struct {
	invoke.Func
	*activations.Hub
}

// waitBench is a control plane behind a write timeout shorter than the waits
// it serves, with an activation q1 that is queued.
type waitBench struct {
	t     *testing.T
	store persistence.Provider
	hub   *activations.Hub
	url   string
}

func newWaitBench(t *testing.T) *waitBench {
	t.Helper()
	b := &waitBench{t: t, store: newStorage(t), hub: &activations.Hub{}}
	queued := domain.Activation{ActivationID: "q1", Tenant: "t_abc123", Namespace: "ns1", Function: "fn1", Status: domain.ActivationQueued, StartMS: 1}
	if ok, err := b.store.StartActivation(t.Context(), queued, time.Hour); err != nil || !ok {
		t.Fatalf("the queued record: %v, %v", ok, err)
	}
	s := newControlServer(b.store, &testutil.FakeMessaging{})
	s.invoker = localInvoker{Hub: b.hub}
	admin := authz.Principal{Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}}
	ts := httptest.NewUnstartedServer(s.router(oneToken{token: "t", principal: admin}))
	ts.Config.WriteTimeout = 200 * time.Millisecond
	ts.Start()
	t.Cleanup(ts.Close)
	b.url = ts.URL + "/v1/tenants/t_abc123/activations/"
	return b
}

// get reads an activation and decodes the answer.
func (b *waitBench) get(path string) (int, map[string]any) {
	b.t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, b.url+path, nil)
	if err != nil {
		b.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer t")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		b.t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	var answer map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		b.t.Fatalf("GET %s: %v", path, err)
	}
	return resp.StatusCode, answer
}

// finish runs q1 to success after delay, as an invoker of this process does.
func (b *waitBench) finish(delay time.Duration) {
	time.Sleep(delay)
	ctx := context.Background()
	rec := domain.Activation{ActivationID: "q1", Tenant: "t_abc123", Namespace: "ns1", Function: "fn1", Status: domain.ActivationRunning, StartMS: 2}
	if ok, err := b.store.StartActivation(ctx, rec, time.Hour); err != nil || !ok {
		b.t.Errorf("start: %v, %v", ok, err)
	}
	rec.Status, rec.EndMS = "success", 3
	if ok, err := b.store.CompleteActivation(ctx, rec, time.Hour); err != nil || !ok {
		b.t.Errorf("complete: %v, %v", ok, err)
	}
	b.hub.Finished("t_abc123", "q1")
}

// A reader that waits is answered once the activation finished, past the
// server's write timeout, and does not wait for its next read of the record.
func TestAReaderThatWaitsIsAnsweredWhenTheActivationFinished(t *testing.T) {
	b := newWaitBench(t)
	go b.finish(400 * time.Millisecond)
	start := time.Now()
	status, answer := b.get("q1?wait=30s")
	if took := time.Since(start); status != http.StatusOK || answer["status"] != "success" || took < 400*time.Millisecond || took > 10*time.Second {
		t.Fatalf("%d %v after %v", status, answer, took)
	}
}

// A wait that ends first answers the record as it is then.
func TestAWaitThatEndsFirstAnswersTheRecordAsItIs(t *testing.T) {
	b := newWaitBench(t)
	start := time.Now()
	status, answer := b.get("q1?wait=1")
	if took := time.Since(start); status != http.StatusOK || answer["status"] != domain.ActivationQueued || took < time.Second {
		t.Fatalf("%d %v after %v", status, answer, took)
	}
	if status, answer := b.get("q1"); status != http.StatusOK || answer["status"] != domain.ActivationQueued {
		t.Fatalf("without a wait: %d %v", status, answer)
	}
}

// A wait that is not a duration is refused, and an activation that is not
// there is not waited for.
func TestAWaitIsADuration(t *testing.T) {
	b := newWaitBench(t)
	for _, wait := range []string{"soon", "-1s", "1.5"} {
		status, answer := b.get("q1?wait=" + wait)
		code, _ := answer["error"].(map[string]any)["code"].(string)
		if status != http.StatusBadRequest || code != string(cserrors.CSValidationFailed) {
			t.Errorf("wait=%s: %d %v", wait, status, answer)
		}
	}
	start := time.Now()
	if status, _ := b.get("missing?wait=30s"); status != http.StatusNotFound || time.Since(start) > 10*time.Second {
		t.Fatalf("a missing activation: %d after %v", status, time.Since(start))
	}
}

func TestWaitOfReadsDurationsAndSeconds(t *testing.T) {
	for raw, want := range map[string]time.Duration{"": 0, "0": 0, "30s": 30 * time.Second, "45": 45 * time.Second, "500ms": 500 * time.Millisecond, "90": time.Minute, "2m": 2 * time.Minute} {
		if got, err := waitOf(raw); err != nil || got != want {
			t.Errorf("waitOf(%q) = %v, %v; want %v", raw, got, err, want)
		}
	}
}

// A client that goes away while it waits is not answered, and its going is
// not a failure of the server.
func TestAReaderThatGoesAwayIsNotAnswered(t *testing.T) {
	store := &testutil.FakePersistence{GetActivationFn: func(context.Context, string, string) (domain.Activation, error) {
		return domain.Activation{ActivationID: "q1", Status: domain.ActivationRunning}, nil
	}}
	s := newControlServer(store, &testutil.FakeMessaging{})
	req := controlRequest(http.MethodGet, "/activation?wait=30s", "", map[string]string{"tenant": "t_abc123", "activation_id": "q1"}, principalWith("t_abc123", "cs:activation:read"))
	ctx, cancel := context.WithTimeout(req.Context(), 50*time.Millisecond)
	defer cancel()
	w := httptest.NewRecorder()
	s.getActivation(w, req.WithContext(ctx))
	if w.Body.Len() != 0 {
		t.Fatalf("answered %d %s", w.Code, w.Body)
	}
}
