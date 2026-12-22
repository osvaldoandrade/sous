//go:build unix

package worker

import (
	"sync"
	"time"
)

// spareWindow is the stretch of time over which the pool counts the fresh
// processes that invocations took.
const spareWindow = time.Second

// spareSizer says how many spare processes the pool keeps ready: as many as
// invocations took fresh processes, spare or started on demand, in the
// busiest window of the recent past, and never fewer than least nor more
// than most. A burst of functions without a process of their own thus finds
// the next burst like it ready, and the spares go back to the least once
// none came for as long as the history reaches back.
type spareSizer struct {
	least, most int

	mu sync.Mutex
	// taken counts the fresh processes taken in each window of the
	// history, by the number of the window modulo its length.
	taken []int
	// current is the number of the window taken was last brought up to:
	// the time since the epoch in windows.
	current int64
}

// newSpareSizer returns a sizer between least and most that looks back over
// history, rounded up to whole windows.
func newSpareSizer(least, most int, history time.Duration) *spareSizer {
	most = max(0, most)
	windows := max(1, int((history+spareWindow-1)/spareWindow))
	return &spareSizer{least: min(max(0, least), most), most: most, taken: make([]int, windows)}
}

// took counts a fresh process that an invocation took at now.
func (s *spareSizer) took(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advance(now)
	s.taken[s.current%int64(len(s.taken))]++
}

// want returns how many spare processes to keep ready at now.
func (s *spareSizer) want(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advance(now)
	busiest := 0
	for _, n := range s.taken {
		busiest = max(busiest, n)
	}
	return min(max(busiest, s.least), s.most)
}

// advance forgets the windows that passed out of the history by now.
func (s *spareSizer) advance(now time.Time) {
	window := now.UnixNano() / int64(spareWindow)
	if window <= s.current {
		return
	}
	size := int64(len(s.taken))
	for w := max(s.current+1, window-size+1); w <= window; w++ {
		s.taken[w%size] = 0
	}
	s.current = window
}
