package runtime

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// recordingCadence is a Cadence frontend that keeps the heartbeats it is
// sent, as "<token> <details>", and answers them with cancel and err.
type recordingCadence struct {
	mu     sync.Mutex
	sent   []string
	cancel bool
	err    error
}

func (c *recordingCadence) RecordActivityTaskHeartbeat(_ context.Context, token, details []byte) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, string(token)+" "+string(details))
	return c.cancel, c.err
}

func (c *recordingCadence) recorded() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.sent...)
}

const heartbeating = `
export default function(event) {
  for (let i = 0; i < 3; i++) {
    cs.cadence.heartbeat({ step: i })
  }
  return { statusCode: 200, body: "done" }
}
`

func runHeartbeats(t *testing.T, cadence CadenceProvider, src string) ExecutionOutput {
	t.Helper()
	r := New(Wiring{Cadence: cadence}, nil)
	req := invocationReq("cadence", map[string]any{}, time.Now().Add(2*time.Second))
	req.CadenceTaskToken = []byte("task-1")
	return r.Execute(t.Context(), buildBundle(t, baseManifest(), src), req)
}

// Every heartbeat of a function reaches Cadence, with the token of the task
// the invocation runs and the details as JSON.
func TestHeartbeatsReachCadence(t *testing.T) {
	cadence := &recordingCadence{}
	if out := runHeartbeats(t, cadence, heartbeating); out.Status != "success" {
		t.Fatalf("out = %+v", out)
	}
	want := []string{`task-1 {"step":0}`, `task-1 {"step":1}`, `task-1 {"step":2}`}
	if got := cadence.recorded(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("heartbeats = %q, want %q", got, want)
	}
}

// Once the workflow asks for the cancellation of the activity, the heartbeat
// throws: a function that does not catch it ends as canceled, and one that
// does may clean up and answer.
func TestAHeartbeatReportsTheCancellation(t *testing.T) {
	cadence := &recordingCadence{cancel: true}
	out := runHeartbeats(t, cadence, heartbeating)
	if out.Status != "error" || out.Error == nil || out.Error.Type != ErrorTypeActivityCanceled || out.ResolvedCode != cserrors.CSCadenceCanceled {
		t.Fatalf("out = %+v, %+v", out, out.Error)
	}
	if got := cadence.recorded(); len(got) != 1 {
		t.Fatalf("the function went on after the cancellation: %q", got)
	}
	caught := runHeartbeats(t, cadence, `
export default function() {
  try {
    cs.cadence.heartbeat("working")
  } catch (e) {
    return { statusCode: 200, body: "cleaned up: " + e.message }
  }
  return { statusCode: 200, body: "not canceled" }
}
`)
	if caught.Status != "success" || !strings.Contains(caught.Result.Body, "cleaned up: ") || !strings.Contains(caught.Result.Body, "cancellation") {
		t.Fatalf("a function that caught the cancellation = %+v", caught)
	}
}

func TestAHeartbeatThatCadenceDoesNotTakeFails(t *testing.T) {
	out := runHeartbeats(t, &recordingCadence{err: errors.New("frontend down")}, heartbeating)
	if out.Status != "error" || out.Error == nil || !strings.Contains(out.Error.Message, "failed to record cadence heartbeat") {
		t.Fatalf("out = %+v, %+v", out, out.Error)
	}
	if out := runHeartbeats(t, nil, heartbeating); out.Status != "error" || !strings.Contains(out.Error.Message, "does not reach Cadence") {
		t.Fatalf("without a Cadence frontend: %+v, %+v", out, out.Error)
	}
	r := New(Wiring{Cadence: &recordingCadence{}}, nil)
	req := invocationReq("cadence", map[string]any{}, time.Now().Add(2*time.Second))
	if out := r.Execute(t.Context(), buildBundle(t, baseManifest(), heartbeating), req); out.Status != "error" || !strings.Contains(out.Error.Message, "no task token") {
		t.Fatalf("without a task token: %+v, %+v", out, out.Error)
	}
}

// A function that catches the cancellation to clean up, and throws it again,
// still ends as canceled.
func TestARethrownCancellationStaysACancellation(t *testing.T) {
	out := runHeartbeats(t, &recordingCadence{cancel: true}, `
export default function() {
  try {
    cs.cadence.heartbeat({ working: true })
  } catch (e) {
    cs.log.info("cleaning up")
    throw e
  }
  return { statusCode: 200, body: "not canceled" }
}
`)
	if out.Status != "error" || out.Error == nil || out.Error.Type != ErrorTypeActivityCanceled {
		t.Fatalf("out = %+v, %+v", out, out.Error)
	}
}

// A local activity of a workflow is no task of Cadence's: its invocation has
// no task token, and its heartbeats do nothing, so that a function written
// to send them runs as a local activity too. Nothing reaches Cadence, and an
// invoker that does not reach Cadence runs it all the same.
func TestTheHeartbeatOfALocalActivityDoesNothing(t *testing.T) {
	for name, cadence := range map[string]CadenceProvider{"an invoker that reaches Cadence": &recordingCadence{cancel: true}, "one that does not": nil} {
		req := invocationReq("cadence", map[string]any{}, time.Now().Add(2*time.Second))
		req.Trigger.Source = map[string]any{"activityId": "local-0", "local": true}
		out := New(Wiring{Cadence: cadence}, nil).Execute(t.Context(), buildBundle(t, baseManifest(), heartbeating), req)
		if out.Status != "success" || out.Result == nil || out.Result.Body != "done" {
			t.Fatalf("%s: out = %+v, %+v", name, out, out.Error)
		}
		if recorder, ok := cadence.(*recordingCadence); ok && len(recorder.recorded()) != 0 {
			t.Fatalf("%s: the heartbeats %q reached Cadence", name, recorder.recorded())
		}
	}
	// What marks the invocation is the source of a Cadence trigger alone.
	req := invocationReq("http", map[string]any{}, time.Now().Add(2*time.Second))
	req.Trigger.Source = map[string]any{"local": true}
	out := New(Wiring{Cadence: &recordingCadence{}}, nil).Execute(t.Context(), buildBundle(t, baseManifest(), heartbeating), req)
	if out.Status != "error" || !strings.Contains(out.Error.Message, "cadence heartbeat only for cadence trigger") {
		t.Fatalf("under another trigger: %+v, %+v", out, out.Error)
	}
}
