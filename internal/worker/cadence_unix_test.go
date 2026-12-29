//go:build unix

package worker

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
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

// The imports of the modules below, in the order of their indices.
func heartbeatImports() []wasmmod.Import {
	i32 := wasmmod.I32
	return []wasmmod.Import{
		{Name: "cs_cadence_heartbeat", Params: []wasmmod.ValueType{i32, i32}, Results: []wasmmod.ValueType{i32}},
		{Name: "cs_fail_last"},
		{Name: "cs_last_error", Params: []wasmmod.ValueType{i32}, Results: []wasmmod.ValueType{i32}},
	}
}

// beating is a cs-wasm module that records heartbeats with details for as
// long as they are recorded, and then lets the failure of the last one
// through with cs_fail_last: the cancellation, when the workflow asked for
// it.
func beating(details string) []byte {
	return wasmmod.Module{Imports: heartbeatImports(), Data: []byte(details), Handle: slices.Concat(
		[]byte{0x03, 0x40}, // loop
		wasmmod.I32Const(0), wasmmod.I32Const(int32(len(details))), wasmmod.Call(0),
		[]byte{0x45, 0x0d, 0x00}, // i32.eqz; br_if 0: recorded, so once more
		[]byte{0x0b},             // end
		wasmmod.Call(1), wasmmod.ReturnEmpty,
	)}.Build()
}

// explaining is a cs-wasm module that records one heartbeat with details and
// answers what cs_last_error says of it.
func explaining(details string) []byte {
	const last = 1024
	load := []byte{0x28, 0x02, 0x00, 0xad} // i32.load; i64.extend_i32_u
	return wasmmod.Module{Imports: heartbeatImports(), Data: []byte(details), Handle: slices.Concat(
		wasmmod.I32Const(0), wasmmod.I32Const(int32(len(details))), wasmmod.Call(0), []byte{0x1a}, // drop
		wasmmod.I32Const(last), wasmmod.Call(2), []byte{0x1a}, // drop
		// The bytes the buffer descriptor at last describes: (ptr << 32) | len.
		wasmmod.I32Const(last), load, wasmmod.I64Const(32), []byte{0x86}, // i64.shl
		wasmmod.I32Const(last+4), load, []byte{0x84}, // i64.or
	)}.Build()
}

// wasmActivityJob is the job of a cs-wasm activity whose function is module.
func wasmActivityJob(t *testing.T, module []byte) Job {
	t.Helper()
	job := jobFor("acme", wasmBundle(t, 64, module), 64, 10*time.Second)
	job.Request.Trigger.Type = "cadence"
	job.Request.CadenceTaskToken = []byte("task-of-the-invocation")
	return job
}

// A heartbeat of a cs-wasm module in a process of its own reaches Cadence
// through the invoker, as that of a cs-js function does: by the token of the
// invocation's task, with the details the module passed. The cancellation
// comes back to the module, which ends canceled.
func TestHeartbeatsOfAModuleCrossTheProcess(t *testing.T) {
	cadence := &taskCadence{cancelAfter: 2}
	h := newHarness(t, func(cfg *Config) { cfg.Cadence = cadence })
	out := h.run(t.Context(), t, wasmActivityJob(t, beating(`{"step": 1}`)))
	if out.Status != "error" || out.Error == nil || out.Error.Type != runtime.ErrorTypeActivityCanceled || out.ResolvedCode != cserrors.CSCadenceCanceled {
		t.Fatalf("outcome = %s %s %+v", out.Status, out.ResolvedCode, out.Error)
	}
	want := []string{`task-of-the-invocation {"step":1}`, `task-of-the-invocation {"step":1}`}
	if got := cadence.heartbeats(); !slices.Equal(got, want) {
		t.Fatalf("heartbeats = %q, want %q", got, want)
	}
}

// What a heartbeat of a module in a process of its own fails with reaches the
// module as it does inside the invoker: the refusal outside a Cadence
// activity, of which Cadence hears nothing, and the failure of an invoker
// that does not reach Cadence.
func TestAHeartbeatOfAModuleFailsInItsProcessAsInTheInvoker(t *testing.T) {
	for _, tc := range []struct {
		name    string
		trigger string
		// reaches says whether the invoker reaches Cadence.
		reaches   bool
		code      cserrors.Code
		retryable bool
		message   string
	}{
		{"outside a Cadence activity", "http", true, cserrors.CSRuntimeCapDenied, false, "cadence heartbeat only for cadence trigger"},
		{"an invoker that does not reach Cadence", "cadence", false, cserrors.CSCadenceHBFailed, true, "does not reach Cadence"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cadence := &taskCadence{}
			h := newHarness(t, func(cfg *Config) {
				if tc.reaches {
					cfg.Cadence = cadence
				}
			})
			job := wasmActivityJob(t, explaining(`{"step": 1}`))
			job.Request.Trigger.Type = tc.trigger
			out := h.run(t.Context(), t, job)
			if out.Status != "success" || out.Result == nil {
				t.Fatalf("outcome = %s %+v", out.Status, out.Error)
			}
			var last struct {
				Code      cserrors.Code `json:"code"`
				Message   string        `json:"message"`
				Retryable *bool         `json:"retryable"`
			}
			if err := json.Unmarshal([]byte(out.Result.Body), &last); err != nil {
				t.Fatalf("the module answered %q: %v", out.Result.Body, err)
			}
			if last.Code != tc.code || last.Retryable == nil || *last.Retryable != tc.retryable || !strings.Contains(last.Message, tc.message) {
				t.Fatalf("cs_last_error answered %s, want %s, retryable %t, a message with %q", out.Result.Body, tc.code, tc.retryable, tc.message)
			}
			if got := cadence.heartbeats(); len(got) != 0 {
				t.Fatalf("Cadence heard %q", got)
			}
		})
	}
}

// The heartbeats of a local activity of a workflow, which has no task in
// Cadence, do nothing in a process of its own either: the function runs to
// its end and nothing reaches Cadence. The invoker records none for such an
// invocation, whatever a process asks.
func TestTheHeartbeatOfALocalActivityDoesNothing(t *testing.T) {
	cadence := &taskCadence{cancelAfter: 1}
	h := newHarness(t, func(cfg *Config) { cfg.Cadence = cadence })
	job := activityJob(t, `export default function() {
  cs.cadence.heartbeat({ step: 1 });
  cs.cadence.heartbeat({ step: 2 });
  return { statusCode: 200, body: "ran to its end" };
}`)
	job.Request.CadenceTaskToken = nil
	job.Request.Trigger.Source = map[string]any{"activityId": "local-0", "local": true}
	out := h.run(t.Context(), t, job)
	if out.Status != "success" || out.Result == nil || out.Result.Body != "ran to its end" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	if err := allowed(job, callMessage{Op: opCadenceHeartbeat}); err != nil {
		t.Fatalf("the invoker refuses the heartbeat of a local activity: %v", err)
	}
	if reply, err := h.pool.heartbeat(t.Context(), job.Request, []byte(`{"step":3}`)); err != nil || reply != "" {
		t.Fatalf("the invoker answered the heartbeat of a local activity with %q, %v", reply, err)
	}
	if got := cadence.heartbeats(); len(got) != 0 {
		t.Fatalf("the heartbeats %q reached Cadence", got)
	}
}
