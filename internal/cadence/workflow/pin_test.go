package workflow

import (
	"reflect"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// The replay ignores the marker that pins a run to its version: a history
// that has it before the markers and the timers of the workflow replays as
// one that does not.
func TestTheReplayIgnoresTheVersionMarker(t *testing.T) {
	src := `export default async function() {
		const value = cs.workflow.sideEffect(() => "computed again");
		await cs.workflow.sleep(1000);
		return value;
	}`
	pin := cadence.HistoryEvent{Type: cadence.EventMarkerRecorded, MarkerName: cadence.VersionMarker, Payload: []byte(`{"function":"flow","version":1}`)}
	effect := cadence.HistoryEvent{Type: cadence.EventMarkerRecorded, MarkerName: "SideEffect", Payload: []byte(`{"id":0,"value":"recorded"}`)}
	timerStarted := cadence.HistoryEvent{Type: cadence.EventTimerStarted, TimerID: "timer-0"}
	timerFired := cadence.HistoryEvent{Type: cadence.EventTimerFired, TimerID: "timer-0"}

	pinned := mustRun(t, src, started(`{}`), decisionStarted(), pin, effect, timerStarted, timerFired, decisionStarted())
	unpinned := mustRun(t, src, started(`{}`), decisionStarted(), effect, timerStarted, timerFired, decisionStarted())
	if !reflect.DeepEqual(pinned, unpinned) || len(pinned) != 1 || completion(t, pinned) != "recorded" {
		t.Fatalf("with the marker the run decided %+v, without it %+v", pinned, unpinned)
	}
	if first := mustRun(t, src, started(`{}`), decisionStarted(), pin); len(first) != 2 || first[0].RecordMarker.MarkerName != "SideEffect" {
		t.Fatalf("a run whose history has the marker alone decided %+v", first)
	}
}
