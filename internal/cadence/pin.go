package cadence

import (
	"encoding/json"
	"fmt"
)

// VersionMarker is the name of the marker that pins a run to the version of
// the workflow function it started with. The poller records it in the first
// decision of a run, before the other decisions, and from then on runs that
// version for the decision and query tasks of the run, whatever version the
// binding names. The replay of the workflow ignores it.
const VersionMarker = "SousVersion"

// PinnedVersion is the version of a workflow function a run is pinned to: the
// details of its VersionMarker.
type PinnedVersion struct {
	Function string `json:"function"`
	Version  int64  `json:"version"`
}

// Marker is the decision that pins a run to v.
func (v PinnedVersion) Marker() Decision {
	details, _ := json.Marshal(v) // a string and a number always encode
	return Decision{Type: DecisionRecordMarker, RecordMarker: &RecordMarkerDecision{MarkerName: VersionMarker, Details: details}}
}

// PinnedVersionOf returns the version the history of a run pins it to, which
// the first VersionMarker of the history names. found is false for a run
// without one: a run whose first decision has not completed, or one that
// started before Sous pinned runs. A marker that names no version is an
// error.
func PinnedVersionOf(history []HistoryEvent) (v PinnedVersion, found bool, err error) {
	for _, ev := range history {
		if ev.Type != EventMarkerRecorded || ev.MarkerName != VersionMarker {
			continue
		}
		if err := json.Unmarshal(ev.Payload, &v); err != nil || v.Function == "" || v.Version <= 0 {
			return PinnedVersion{}, true, fmt.Errorf("the %s marker of the run, %q, names no version of a function", VersionMarker, ev.Payload)
		}
		return v, true, nil
	}
	return PinnedVersion{}, false, nil
}
