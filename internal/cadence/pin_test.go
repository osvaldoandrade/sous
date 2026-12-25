package cadence

import (
	"strings"
	"testing"
)

func versionMarker(details string) HistoryEvent {
	return HistoryEvent{Type: EventMarkerRecorded, MarkerName: VersionMarker, Payload: []byte(details)}
}

// The marker of a pinned version names the function and the version, and the
// history of a run gives them back: the first such marker of the history.
func TestARunIsPinnedToTheVersionItsMarkerNames(t *testing.T) {
	marker := PinnedVersion{Function: "order-workflow", Version: 3}.Marker()
	if marker.Type != DecisionRecordMarker || marker.RecordMarker == nil || marker.RecordMarker.MarkerName != "SousVersion" ||
		string(marker.RecordMarker.Details) != `{"function":"order-workflow","version":3}` {
		t.Fatalf("marker = %+v", marker.RecordMarker)
	}
	history := []HistoryEvent{
		{Type: EventWorkflowExecutionStarted},
		{Type: EventMarkerRecorded, MarkerName: "SideEffect", Payload: []byte(`{"id":0,"value":1}`)},
		versionMarker(string(marker.RecordMarker.Details)),
		versionMarker(`{"function":"another","version":9}`),
	}
	v, found, err := PinnedVersionOf(history)
	if err != nil || !found || v != (PinnedVersion{Function: "order-workflow", Version: 3}) {
		t.Fatalf("PinnedVersionOf = %+v, %v, %v", v, found, err)
	}
}

// A run without the marker is not pinned; a marker that names no version is
// an error, not a run without a pin.
func TestARunWithoutAValidMarkerIsNotPinned(t *testing.T) {
	if v, found, err := PinnedVersionOf([]HistoryEvent{{Type: EventWorkflowExecutionStarted}}); found || err != nil || v != (PinnedVersion{}) {
		t.Fatalf("a run without the marker: %+v, %v, %v", v, found, err)
	}
	for _, details := range []string{`not json`, `{"function":"f"}`, `{"version":2}`, `{"function":"f","version":-1}`, `{"function":3,"version":1}`} {
		if _, found, err := PinnedVersionOf([]HistoryEvent{versionMarker(details)}); !found || err == nil || !strings.Contains(err.Error(), "names no version") {
			t.Errorf("the marker %s: found %v, %v", details, found, err)
		}
	}
}
