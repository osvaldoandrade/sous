package wasm

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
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
	return slices.Clone(c.sent)
}

// activity is the invocation of a Cadence activity, whose task has the token
// task-1.
func activity(deadline time.Duration) domain.InvocationRequest {
	request := invocation(deadline)
	request.Trigger = domain.Trigger{Type: "cadence", Source: map[string]any{}}
	request.CadenceTaskToken = []byte("task-1")
	return request
}

// activityRunner is a runner whose heartbeats go to cadence, and whose result
// holds the memory of a guest.
func activityRunner(cadence rt.CadenceProvider) *Runner {
	return New(rt.Wiring{Cadence: cadence, MaxResultBytes: 4 << 20})
}

// jsActivity runs a cs-js function with the body given as the activity of
// activity, its heartbeats going to cadence.
func jsActivity(t *testing.T, cadence rt.CadenceProvider, body string) rt.ExecutionOutput {
	t.Helper()
	manifest := defaultManifest()
	manifest.Runtime, manifest.Entry = domain.RuntimeCSJS, "function.js"
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	js, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": raw, "function.js": []byte("export default function () { " + body + " }")})
	if err != nil {
		t.Fatal(err)
	}
	return rt.New(rt.Wiring{Cadence: cadence}, nil).Execute(t.Context(), js, activity(2*time.Second))
}

// A module that runs as a Cadence activity records heartbeats with
// cs_cadence_heartbeat: each reaches the Cadence of the runner's wiring with
// the token of the task of the invocation and the details the module passed,
// as JSON, as the heartbeats of a cs-js function do. No bytes, and the JSON
// null, record no details; a number is recorded as the module wrote it.
func TestAModuleRecordsHeartbeats(t *testing.T) {
	fromWasm, fromJS := &recordingCadence{}, &recordingCadence{}
	g := newGuest()
	details := []string{`{"step": 1, "of": 3}`, `"working"`, `[1, "two", null]`, `null`, ``, `{"n": 12345678901234567890}`}
	for _, d := range details {
		g.call("cs_cadence_heartbeat", g.text(d)...)
	}
	out, mem := g.runAs(t.Context(), t, activityRunner(fromWasm), defaultManifest(), activity(5*time.Second))
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	for n := range details {
		if got := mem.returned(n); got != int64(StatusOK) {
			t.Errorf("the heartbeat with the details %q returned %d, want %d", details[n], got, StatusOK)
		}
	}
	want := []string{`task-1 {"of":3,"step":1}`, `task-1 "working"`, `task-1 [1,"two",null]`, `task-1 `, `task-1 `, `task-1 {"n":12345678901234567890}`}
	if got := fromWasm.recorded(); !slices.Equal(got, want) {
		t.Fatalf("Cadence recorded %q, want %q", got, want)
	}

	js := jsActivity(t, fromJS, `cs.cadence.heartbeat({ step: 1, of: 3 }); cs.cadence.heartbeat("working"); cs.cadence.heartbeat([1, "two", null]); cs.cadence.heartbeat(null); cs.cadence.heartbeat()`)
	if js.Status != "success" {
		t.Fatalf("cs-js: %s %+v", js.Status, js.Error)
	}
	// The last heartbeat has a number no number of JavaScript holds.
	if got := fromJS.recorded(); !slices.Equal(got, want[:5]) {
		t.Errorf("cs-js recorded %q, cs-wasm %q for the same details", got, want[:5])
	}
}

// Outside a Cadence activity the heartbeat is refused, as every runtime
// refuses it (runtime.HeartbeatCheck): the status of a refusal, the refusal
// for cs_last_error, and nothing for Cadence.
func TestAHeartbeatOutsideAnActivityIsRefused(t *testing.T) {
	cadence := &recordingCadence{}
	request := invocation(5 * time.Second)
	var refusal *cserrors.CSError
	if !errors.As(rt.HeartbeatCheck(request), &refusal) || refusal.Code != cserrors.CSRuntimeCapDenied {
		t.Fatalf("an invocation by the API is refused with %v", rt.HeartbeatCheck(request))
	}
	g := newGuest()
	last := g.buffer(8)
	g.call("cs_cadence_heartbeat", g.text(`{"step":1}`)...)
	g.call("cs_last_error", at(last))
	out, mem := g.runAs(t.Context(), t, activityRunner(cadence), defaultManifest(), request)
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	if got := mem.returned(0); got != int64(StatusErrCapDenied) {
		t.Errorf("the heartbeat returned %d, want %d", got, StatusErrCapDenied)
	}
	failure := mem.lastError(t, last)
	if failure.Code != string(refusal.Code) || failure.Message != refusal.Message || failure.Retryable == nil || *failure.Retryable {
		t.Errorf("cs_last_error answered %+v (retryable %v), want %s: %s, not retryable", failure, deref(failure.Retryable), refusal.Code, refusal.Message)
	}
	if got := cadence.recorded(); len(got) != 0 {
		t.Errorf("Cadence recorded %q of an invocation that is no activity", got)
	}
}

// Once the workflow asked to cancel the activity, the heartbeat tells the
// module: with a status of its own, so that a module knows without reading
// more, and with CS_CADENCE_CANCELED for cs_last_error, the code the
// heartbeat of a cs-js and of a cs-python function fails with. A module that
// takes it may clean up and answer.
func TestAHeartbeatTellsTheModuleOfTheCancellation(t *testing.T) {
	cadence := &recordingCadence{cancel: true}
	g := newGuest()
	last := g.buffer(8)
	g.call("cs_cadence_heartbeat", g.text(`{"step":1}`)...)
	g.call("cs_last_error", at(last))
	g.call("cs_log_write", append([][]byte{wasmmod.I32Const(0)}, g.text("cleaned up")...)...)
	out, mem := g.runAs(t.Context(), t, activityRunner(cadence), defaultManifest(), activity(5*time.Second))
	if mem == nil {
		t.Fatalf("a module that took the cancellation: status = %s, error = %+v", out.Status, out.Error)
	}
	if got := mem.returned(0); got != int64(StatusErrCanceled) {
		t.Errorf("the heartbeat returned %d, want %d", got, StatusErrCanceled)
	}
	failure := mem.lastError(t, last)
	if failure.Code != string(cserrors.CSCadenceCanceled) || failure.Retryable == nil || *failure.Retryable || !strings.Contains(failure.Message, "cancellation") {
		t.Errorf("cs_last_error answered %+v (retryable %v), want %s, not retryable", failure, deref(failure.Retryable), cserrors.CSCadenceCanceled)
	}
	if !slices.Equal(out.Logs, []string{"[info] cleaned up"}) {
		t.Errorf("the log of a module that cleaned up is %q", out.Logs)
	}
	if got := cadence.recorded(); !slices.Equal(got, []string{`task-1 {"step":1}`}) {
		t.Errorf("Cadence recorded %q", got)
	}
}

// A module that does not handle the cancellation lets it through with
// cs_fail_last, and ends as a cs-js function ends that does not catch the
// error of its heartbeat: canceled, which the poller answers Cadence as the
// cancellation of the activity.
func TestAModuleThatLetsTheCancellationThroughEndsCanceled(t *testing.T) {
	cadence := &recordingCadence{cancel: true}
	g := newGuest()
	g.call("cs_cadence_heartbeat", g.text(`{"step":1}`)...)
	g.call("cs_fail_last")
	g.call("cs_cadence_heartbeat", g.text(`{"step":2}`)...)
	fromWasm, _ := g.runAs(t.Context(), t, activityRunner(cadence), defaultManifest(), activity(5*time.Second))
	if fromWasm.Status != "error" || fromWasm.Error == nil || fromWasm.Error.Type != rt.ErrorTypeActivityCanceled || fromWasm.ResolvedCode != cserrors.CSCadenceCanceled {
		t.Fatalf("cs-wasm: %s %s %+v", fromWasm.Status, fromWasm.ResolvedCode, fromWasm.Error)
	}
	if want := string(cserrors.CSCadenceCanceled) + ": "; !strings.HasPrefix(fromWasm.Error.Message, want) {
		t.Errorf("the message is %q, without %q in front", fromWasm.Error.Message, want)
	}
	if got := cadence.recorded(); len(got) != 1 {
		t.Errorf("the module went on after cs_fail_last: %q", got)
	}
	fromJS := jsActivity(t, &recordingCadence{cancel: true}, `cs.cadence.heartbeat({ step: 1 })`)
	if !sameFailure(fromWasm, fromJS) {
		t.Errorf("cs-wasm failed with %s %+v, cs-js with %s %+v", fromWasm.ResolvedCode, fromWasm.Error, fromJS.ResolvedCode, fromJS.Error)
	}
}

// A heartbeat that cannot be recorded returns a status that says what kind of
// failure it is, and leaves the failure for cs_last_error: the details are an
// argument the host cannot take, or Cadence could not be told, which calling
// again may change. The invocation goes on.
func TestAHeartbeatThatIsNotRecordedSaysWhy(t *testing.T) {
	withoutToken := activity(5 * time.Second)
	withoutToken.CadenceTaskToken = nil
	for _, tc := range []struct {
		name      string
		cadence   rt.CadenceProvider
		request   domain.InvocationRequest
		call      func(g *guest)
		status    int32
		code      cserrors.Code
		retryable bool
		message   string
		reached   int
	}{
		{name: "details out of the memory", cadence: &recordingCadence{}, call: func(g *guest) {
			g.call("cs_cadence_heartbeat", wasmmod.I32Const(65000), wasmmod.I32Const(1000))
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed, message: "the details"},
		{name: "details that are not JSON", cadence: &recordingCadence{}, call: func(g *guest) {
			g.call("cs_cadence_heartbeat", g.text(`half way`)...)
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed, message: "not JSON"},
		{name: "details with more after their JSON", cadence: &recordingCadence{}, call: func(g *guest) {
			g.call("cs_cadence_heartbeat", g.text(`{"step":1} {"step":2}`)...)
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed, message: "not JSON"},
		{name: "a Cadence that does not take it", cadence: &recordingCadence{err: errors.New("frontend down")}, call: func(g *guest) {
			g.call("cs_cadence_heartbeat", g.text(`{"step":1}`)...)
		}, status: StatusErrHostFailure, code: cserrors.CSCadenceHBFailed, retryable: true, message: "frontend down", reached: 1},
		{name: "a runner that reaches no Cadence", call: func(g *guest) {
			g.call("cs_cadence_heartbeat", g.text(`{"step":1}`)...)
		}, status: StatusErrHostFailure, code: cserrors.CSCadenceHBFailed, retryable: true, message: "does not reach Cadence"},
		{name: "an activity without the token of its task", cadence: &recordingCadence{}, request: withoutToken, call: func(g *guest) {
			g.call("cs_cadence_heartbeat", g.text(`{"step":1}`)...)
		}, status: StatusErrHostFailure, code: cserrors.CSCadenceHBFailed, retryable: true, message: "no task token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := tc.request
			if request.ActivationID == "" {
				request = activity(5 * time.Second)
			}
			g := newGuest()
			tc.call(g)
			last := g.buffer(8)
			g.call("cs_last_error", at(last))
			out, mem := g.runAs(t.Context(), t, activityRunner(tc.cadence), defaultManifest(), request)
			if mem == nil {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
			if got := mem.returned(0); got != int64(tc.status) {
				t.Errorf("the heartbeat returned %d, want %d", got, tc.status)
			}
			failure := mem.lastError(t, last)
			if failure.Code != string(tc.code) || failure.Retryable == nil || *failure.Retryable != tc.retryable || !strings.Contains(failure.Message, tc.message) {
				t.Errorf("cs_last_error answered %+v (retryable %v), want %s, retryable %t, a message with %q", failure, deref(failure.Retryable), tc.code, tc.retryable, tc.message)
			}
			if cadence, ok := tc.cadence.(*recordingCadence); ok && len(cadence.recorded()) != tc.reached {
				t.Errorf("Cadence was reached %d times, want %d: %q", len(cadence.recorded()), tc.reached, cadence.recorded())
			}
		})
	}
}

// The status of the cancellation is the heartbeat's alone: of the codes a
// host call fails with, only CS_CADENCE_CANCELED has it, so that no import a
// module was built against answers a status the module does not know.
func TestOnlyTheCancellationHasItsStatus(t *testing.T) {
	for code := range rt.HostCallErrorCodes() {
		if got := statusOfCode(code); (got == StatusErrCanceled) != (code == cserrors.CSCadenceCanceled) {
			t.Errorf("%s has the status %d", code, got)
		}
	}
}
