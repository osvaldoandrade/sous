package python

import (
	"testing"
	"time"
)

// The system holds an interpreter to its processor time by the ticks it
// charged it, and reports afterwards the time the interpreter ran. On a
// machine that shares its processors the two differ by more than a tick, and
// the limit comes before the reported time reaches it: an interpreter the
// system killed close to its limit ended at it. One that ended in any other
// way, or was killed far from the limit, did not.
func TestAnInterpreterKilledCloseToItsProcessorTimeEndedAtIt(t *testing.T) {
	const limit = 11 * time.Second
	for _, c := range []struct {
		name   string
		used   time.Duration
		killed bool
		want   bool
	}{
		{"killed at the limit", limit, true, true},
		{"killed a tick below the limit", limit - 4*time.Millisecond, true, true},
		{"killed with a tenth of the limit not reported", limit - limit/10, true, true},
		{"killed with an eighth of the limit not reported", limit - limit/8, true, true},
		{"killed with a quarter of the limit left", limit - limit/4, true, false},
		{"killed at half the limit", limit / 2, true, false},
		{"killed before it used any", 0, true, false},
		{"ended by itself a tick below the limit", limit - 4*time.Millisecond, false, true},
		{"ended by itself with a tenth of the limit left", limit - limit/10, false, false},
		{"ended by itself at half the limit", limit / 2, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := endedAtCPULimit(c.used, limit, c.killed); got != c.want {
				t.Fatalf("endedAtCPULimit(%v of %v, killed %v) = %v, want %v", c.used, limit, c.killed, got, c.want)
			}
		})
	}
}
