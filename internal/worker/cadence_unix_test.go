//go:build unix

package worker

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/runtime"
)

// taskCadence is a Cadence frontend that keeps the heartbeats it is sent, as
// "<token> <details>", and asks to cancel the activity after cancelAfter of
// them (never when zero).
type taskCadence struct {
	mu          sync.Mutex
	sent        []string
	cancelAfter int
}

func (c *taskCadence) RecordActivityTaskHeartbeat(_ context.Context, token, details []byte) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, string(token)+" "+string(details))
	return c.cancelAfter > 0 && len(c.sent) >= c.cancelAfter, nil
}

func (c *taskCadence) heartbeats() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.sent...)
}

func activityJob(t *testing.T, source string) Job {
	t.Helper()
	job := jobFor("acme", jsBundle(t, 64, source), 64, 10*time.Second)
	job.Request.Trigger.Type = "cadence"
	job.Request.CadenceTaskToken = []byte("task-of-the-invocation")
	return job
}

// A heartbeat of a function in a process of its own reaches Cadence through
// the invoker, by the token of the invocation's task, and a cancellation
// comes back to the function.
func TestHeartbeatsCrossTheProcess(t *testing.T) {
	cadence := &taskCadence{cancelAfter: 2}
	h := newHarness(t, func(cfg *Config) { cfg.Cadence = cadence })
	out := h.run(t.Context(), t, activityJob(t, `export default function() {
  cs.cadence.heartbeat({ step: 1 });
  cs.cadence.heartbeat({ step: 2 });
  cs.cadence.heartbeat({ step: 3 });
  return { statusCode: 200, body: "not canceled" };
}`))
	if out.Status != "error" || out.Error == nil || out.Error.Type != runtime.ErrorTypeActivityCanceled {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	want := []string{`task-of-the-invocation {"step":1}`, `task-of-the-invocation {"step":2}`}
	if got := cadence.heartbeats(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("heartbeats = %q, want %q", got, want)
	}
}

// An invoker that does not reach Cadence fails the heartbeat, not the process.
func TestAHeartbeatWithoutCadenceFails(t *testing.T) {
	h := newHarness(t)
	out := h.run(t.Context(), t, activityJob(t, `export default function() {
  try { cs.cadence.heartbeat("x") } catch (e) { return { statusCode: 200, body: String(e) } }
  return { statusCode: 200, body: "recorded" };
}`))
	if out.Status != "success" || !strings.Contains(out.Result.Body, "CS_CADENCE_HEARTBEAT_FAILED") {
		t.Fatalf("outcome = %s %+v %+v", out.Status, out.Error, out.Result)
	}
}
