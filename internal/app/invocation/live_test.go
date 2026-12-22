package invocation

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// The log of an invocation is written while its function runs when its
// version's log is live and its activation is recorded at all: a sampling
// that records nothing writes nothing.
func TestTheLogOfAnInvocationIsLiveWhenItsVersionSaysSoAndItIsRecorded(t *testing.T) {
	for _, tt := range []struct {
		logs     string
		recorded bool
		want     bool
	}{
		{domain.LogsLive, true, true},
		{domain.LogsLive, false, false},
		{domain.LogsEnd, true, false},
		{"", true, false},
	} {
		if got := LiveLogged(domain.VersionConfig{Logs: tt.logs}, tt.recorded); got != tt.want {
			t.Errorf("LiveLogged(%q, recorded %v) = %v", tt.logs, tt.recorded, got)
		}
	}
}

// A live log is kept whatever the sampling says of the log, and the rest of
// what the sampling keeps is as it said.
func TestALiveLogIsKept(t *testing.T) {
	for _, keep := range []Keep{{}, {Full: true, Reason: "tail"}, {Logs: true, Full: true, Reason: "always"}} {
		got := KeepLive(keep)
		if !got.Logs || got.Full != keep.Full || got.Reason != keep.Reason {
			t.Errorf("KeepLive(%+v) = %+v", keep, got)
		}
	}
}
