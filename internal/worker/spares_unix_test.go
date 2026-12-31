//go:build unix

package worker

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// The pool wants as many spares ready as fresh processes were taken in the
// busiest second of its history, between its bounds, and forgets a second
// once it passed out of the history.
func TestTheSparesFollowTheFreshProcessesTaken(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	sizer := newSpareSizer(1, 6, 3*time.Second)
	for _, step := range []struct {
		name    string
		advance time.Duration
		took    int
		want    int
	}{
		{"none taken yet", 0, 0, 1},
		{"one taken", 0, 1, 1},
		{"three in the same second", 0, 2, 3},
		{"a quieter second", time.Second, 1, 3},
		{"the busy second is the last of the history", time.Second, 0, 3},
		{"it passed out of the history", time.Second, 0, 1},
		{"more than the bound in a second", time.Second, 9, 6},
		{"a long quiet", time.Hour, 0, 1},
		{"the clock went back", -time.Minute, 2, 2},
	} {
		clock.advance(step.advance)
		for range step.took {
			sizer.took(clock.Now())
		}
		if got := sizer.want(clock.Now()); got != step.want {
			t.Fatalf("%s: want %d spares, the sizer says %d", step.name, step.want, got)
		}
	}

	// The bounds hold whatever they are given.
	for _, tc := range []struct{ least, most, took, want int }{
		{least: 0, most: 0, took: 5, want: 0},
		{least: 3, most: 2, took: 0, want: 2},
		{least: -1, most: 4, took: 0, want: 0},
		{least: 2, most: 4, took: 3, want: 3},
	} {
		s := newSpareSizer(tc.least, tc.most, time.Minute)
		for range tc.took {
			s.took(clock.Now())
		}
		if got := s.want(clock.Now()); got != tc.want {
			t.Errorf("between %d and %d after %d taken: %d, want %d", tc.least, tc.most, tc.took, got, tc.want)
		}
	}
}

// An idle pool keeps few spare processes; a burst of functions without a
// process of their own grows the spares to the bound, for the next burst;
// and once the burst is past the history, they go back to the least.
//
// The pool counts the processes taken by its clock, and the test holds that
// clock: how long the processes take to start, which a busy machine
// stretches, is no time of the history.
func TestThePoolSizesItsSparesByTheProcessesTaken(t *testing.T) {
	const history = 3 * time.Second
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep, c.KeptIdle, c.now = 4, 0, history, clock.Now })
	waitFor := func(what string, done func() bool) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for !done() {
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d spare processes ready", what, len(h.pool.spares))
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	waitFor("an idle pool keeps none ready beyond the least, 0", func() bool { return len(h.pool.spares) == 0 })

	raw := jsBundle(t, 64, `export default function() { return { statusCode: 200, body: "ok" } }`)
	burst := func() {
		var wg sync.WaitGroup
		for i := range 4 {
			wg.Go(func() {
				out, err := h.pool.Execute(context.Background(), jobFor(fmt.Sprintf("t%d", i), raw, 64, 20*time.Second))
				if err != nil || out.Status != "success" {
					t.Errorf("Execute = %s %+v, %v", out.Status, out.Error, err)
				}
			})
		}
		wg.Wait()
	}
	burst()
	waitFor("after a burst of 4 fresh processes, 4 wait ready", func() bool { return len(h.pool.spares) == 4 })
	before := len(h.starts())
	burst()
	for i, how := range h.starts()[before:] {
		if how != StartSpare {
			t.Fatalf("invocation %d of the second burst started as %s", i, how)
		}
	}
	waitFor("the second burst is replaced too", func() bool { return len(h.pool.spares) == 4 })

	// The last second of the history still knows of the bursts.
	clock.advance(history - time.Second)
	h.pool.trimSpares()
	if ready := len(h.pool.spares); ready != 4 {
		t.Fatalf("within the history of %v, %d spare processes are left of the 4 of the bursts", history, ready)
	}
	clock.advance(time.Second)
	waitFor("once the bursts are past the history, the spares go back to the least", func() bool { return len(h.pool.spares) == 0 })
}
