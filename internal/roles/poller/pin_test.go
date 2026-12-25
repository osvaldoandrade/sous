package poller

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// flowVersions are the versions of the function flow of the tests, by number,
// each with the bundle of its source and the digest the version records, and
// the alias prod, which names current.
type flowVersions struct {
	bundles map[int64][]byte
	digests map[int64]string
	current int64
	// deleted makes the function deleted; denied is a version whose cadence
	// roles leave the poller out.
	deleted bool
	denied  int64
}

func newFlowVersions(t *testing.T, current int64, sources map[int64]string) *flowVersions {
	t.Helper()
	f := &flowVersions{bundles: map[int64][]byte{}, digests: map[int64]string{}, current: current}
	for version, source := range sources {
		f.bundles[version] = buildWorkflowBundle(t, source)
		f.digests[version] = bundleSHA(f.bundles[version])
	}
	return f
}

// store reads the versions as the storage does: a version number resolves to
// itself, and the alias to the current version.
func (f *flowVersions) store() *testutil.FakePersistence {
	return &testutil.FakePersistence{
		GetFunctionFn: func(_ context.Context, tenant, namespace, name string) (domain.Function, error) {
			fn := domain.Function{Tenant: tenant, Namespace: namespace, Name: name}
			if f.deleted {
				fn.DeletedAtMS = new(int64(1))
			}
			return fn, nil
		},
		ResolveVersionFn: func(_ context.Context, _, _, _, _ string, version int64) (int64, error) {
			if version > 0 {
				return version, nil
			}
			return f.current, nil
		},
		GetVersionFn: func(_ context.Context, _, _, _ string, version int64) (domain.Version, error) {
			digest, ok := f.digests[version]
			if !ok {
				return domain.Version{}, persistence.NotFound("version")
			}
			roles := []string{"role:cadence"}
			if version == f.denied {
				roles = []string{"role:another"}
			}
			return domain.Version{Version: version, SHA256: digest, Config: domain.VersionConfig{Authz: domain.VersionAuthz{InvokeCadenceRoles: roles}}}, nil
		},
		GetBundleFn: func(_ context.Context, _, _, _, sha string) ([]byte, error) {
			for version, digest := range f.digests {
				if digest == sha {
					return f.bundles[version], nil
				}
			}
			return nil, persistence.NotFound("bundle")
		},
	}
}

// The two versions of the workflow of the tests decide differently: the
// first waits a minute and completes with "v1", the second records a value,
// waits a second and completes with "v2". Each answers the query version.
var twoVersions = map[int64]string{
	1: `export default async function() {
		cs.workflow.setQueryHandler("version", () => 1);
		await cs.workflow.sleep(60000);
		return "v1";
	}`,
	2: `export default async function() {
		cs.workflow.setQueryHandler("version", () => 2);
		cs.workflow.sideEffect(() => "only v2 records this");
		await cs.workflow.sleep(1000);
		return "v2";
	}`,
}

func pinMarker(details string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: cadence.EventMarkerRecorded, MarkerName: cadence.VersionMarker, Payload: []byte(details)}
}

// timerFiredRun is the history of a run whose first decision pinned it to
// pin and started the timer of the first version, which fired.
func timerFiredRun(pin string) []cadence.HistoryEvent {
	return runHistory(startedEvent, decisionEvent, cadence.HistoryEvent{Type: "DecisionTaskCompleted"}, pinMarker(pin),
		cadence.HistoryEvent{Type: cadence.EventTimerStarted, TimerID: "timer-0"},
		cadence.HistoryEvent{Type: cadence.EventTimerFired, TimerID: "timer-0"}, decisionEvent)
}

// pinOf decodes the version a decision pins a run to, or fails the test when
// the decision pins nothing.
func pinOf(t *testing.T, d cadence.Decision) cadence.PinnedVersion {
	t.Helper()
	if d.RecordMarker == nil || d.RecordMarker.MarkerName != cadence.VersionMarker {
		t.Fatalf("the decision %+v pins no version", d)
	}
	var v cadence.PinnedVersion
	if err := json.Unmarshal(d.RecordMarker.Details, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// completedWith is the result a run completes with, or fails the test when
// the decisions do not complete the run.
func completedWith(t *testing.T, decisions []cadence.Decision) string {
	t.Helper()
	if len(decisions) == 0 || decisions[len(decisions)-1].CompleteWorkflowExecution == nil {
		t.Fatalf("the decisions %+v do not complete the run", decisions)
	}
	return string(decisions[len(decisions)-1].CompleteWorkflowExecution.Result)
}

// The first decision of a run pins it to the version that runs it, the one
// the binding names, by its alias or its number: the marker comes before
// the decisions of the workflow.
func TestTheFirstDecisionOfARunPinsItsVersion(t *testing.T) {
	for name, tc := range map[string]struct {
		ref  domain.Ref
		want cadence.PinnedVersion
		next cadence.DecisionType
	}{
		"by the alias":  {domain.Ref{Function: "flow", Alias: "prod"}, cadence.PinnedVersion{Function: "flow", Version: 2}, cadence.DecisionRecordMarker},
		"by the number": {domain.Ref{Function: "flow", Version: 1}, cadence.PinnedVersion{Function: "flow", Version: 1}, cadence.DecisionStartTimer},
	} {
		t.Run(name, func(t *testing.T) {
			binding := flowBinding()
			binding.ActivityMap["Flow"] = tc.ref
			got := answerTask(t, newFlowVersions(t, 2, twoVersions).store(), binding, &cadence.DecisionTask{History: runHistory(startedEvent, decisionEvent)})
			if !got.completed || len(got.decisions) < 2 {
				t.Fatalf("the first decision was answered %+v", got)
			}
			if pin := pinOf(t, got.decisions[0]); pin != tc.want {
				t.Fatalf("the run was pinned to %+v, want %+v", pin, tc.want)
			}
			if next := got.decisions[1]; next.Type != tc.next || (next.RecordMarker != nil && next.RecordMarker.MarkerName == cadence.VersionMarker) {
				t.Fatalf("the decisions after the pin are %+v, want those of version %d", got.decisions[1:], tc.want.Version)
			}
		})
	}
}

// A run pinned to a version runs it for its decision and query tasks, after
// the alias moved to a version that decides differently; it is not pinned
// again.
func TestAPinnedRunRunsItsVersion(t *testing.T) {
	store := newFlowVersions(t, 2, twoVersions).store()
	decided := answerTask(t, store, flowBinding(), &cadence.DecisionTask{PreviousStartedEventID: 2, History: timerFiredRun(`{"function":"flow","version":1}`)})
	if len(decided.decisions) != 1 || completedWith(t, decided.decisions) != `"v1"` {
		t.Fatalf("the pinned run decided %+v, want the completion of version 1 alone", decided.decisions)
	}
	queried := answerTask(t, store, flowBinding(), &cadence.DecisionTask{
		PreviousStartedEventID: 2, History: timerFiredRun(`{"function":"flow","version":1}`), Query: &cadence.Query{Type: "version"},
	})
	if len(queried.queries) != 1 || string(queried.queries[0].Answer) != "1" {
		t.Fatalf("the pinned run answered %+v, want the answer of version 1", queried.queries)
	}
}

// A run without the marker, which started before runs were pinned, runs the
// version the binding names at each task, and is not pinned in its middle.
func TestARunWithoutThePinRunsTheVersionOfTheBinding(t *testing.T) {
	history := runHistory(startedEvent, decisionEvent, cadence.HistoryEvent{Type: "DecisionTaskCompleted"},
		cadence.HistoryEvent{Type: cadence.EventTimerStarted, TimerID: "timer-0"},
		cadence.HistoryEvent{Type: cadence.EventTimerFired, TimerID: "timer-0"}, decisionEvent)
	got := answerTask(t, newFlowVersions(t, 1, twoVersions).store(), flowBinding(), &cadence.DecisionTask{PreviousStartedEventID: 2, History: history})
	if len(got.decisions) != 1 || completedWith(t, got.decisions) != `"v1"` {
		t.Fatalf("the run decided %+v, want the completion of the version prod names alone", got.decisions)
	}
}

// A first decision that fails pins nothing: its next attempt runs the version
// the binding names then, and pins that one.
func TestAFailedFirstDecisionPinsNothing(t *testing.T) {
	versions := newFlowVersions(t, 1, map[int64]string{
		1: `export default async function() { throw new Error("a bug in the first version") }`,
		2: twoVersions[2],
	})
	failed := answerTask(t, versions.store(), flowBinding(), &cadence.DecisionTask{History: runHistory(startedEvent, decisionEvent)})
	if failed.completed || !strings.Contains(failed.failure, "a bug in the first version") {
		t.Fatalf("the first decision was answered %+v, want failed", failed)
	}
	versions.current = 2
	retried := answerTask(t, versions.store(), flowBinding(), &cadence.DecisionTask{
		History: runHistory(startedEvent, decisionEvent, cadence.HistoryEvent{Type: "DecisionTaskFailed"}, decisionEvent),
	})
	if !retried.completed || len(retried.decisions) == 0 {
		t.Fatalf("the next attempt was answered %+v", retried)
	}
	if pin := pinOf(t, retried.decisions[0]); pin != (cadence.PinnedVersion{Function: "flow", Version: 2}) {
		t.Fatalf("the next attempt pinned the run to %+v, want version 2", pin)
	}
}

// The version a run is pinned to runs only after the checks of the version a
// binding names: the binding maps the workflow type still, the function is
// not deleted, the version is there and allows the poller, and its bundle
// matches its digest. A marker that names no version fails the task too.
func TestAPinnedVersionIsCheckedAsTheBindingsIs(t *testing.T) {
	unmapped := flowBinding()
	unmapped.ActivityMap = map[string]domain.Ref{}
	for name, tc := range map[string]struct {
		pin     string
		binding domain.WorkerBinding
		change  func(*flowVersions)
		want    string
	}{
		"a workflow type the binding no longer maps": {`{"function":"flow","version":1}`, unmapped, nil, "mapping_not_found"},
		"a deleted function":                         {`{"function":"flow","version":1}`, flowBinding(), func(f *flowVersions) { f.deleted = true }, "function_not_runnable"},
		"a version that is gone":                     {`{"function":"flow","version":7}`, flowBinding(), nil, "version_not_found"},
		"a version that does not allow the poller":   {`{"function":"flow","version":1}`, flowBinding(), func(f *flowVersions) { f.denied = 1 }, "role_missing"},
		"a bundle that does not match its digest":    {`{"function":"flow","version":1}`, flowBinding(), func(f *flowVersions) { f.bundles[1] = []byte("another bundle") }, "bundle sha mismatch"},
		"a marker that names no version":             {`{"function":"flow"}`, flowBinding(), nil, "names no version"},
	} {
		t.Run(name, func(t *testing.T) {
			versions := newFlowVersions(t, 2, twoVersions)
			if tc.change != nil {
				tc.change(versions)
			}
			got := answerTask(t, versions.store(), tc.binding, &cadence.DecisionTask{PreviousStartedEventID: 2, History: timerFiredRun(tc.pin)})
			if got.completed || !strings.Contains(got.failure, tc.want) {
				t.Fatalf("the task was answered %+v, want failed with %q", got, tc.want)
			}
		})
	}
}
