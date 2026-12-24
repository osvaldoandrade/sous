package livelog

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// store records the parts written, and fails or holds them as told.
type store struct {
	mu    sync.Mutex
	parts []domain.LiveLogPart
	// fail fails the next writes, as many as it holds.
	fail int
	// hold makes a write wait until its context ends.
	hold bool
	// wrote gets every part, written or not.
	wrote chan domain.LiveLogPart
}

func newStore() *store { return &store{wrote: make(chan domain.LiveLogPart, 64)} }

func (s *store) AppendLiveLog(ctx context.Context, part domain.LiveLogPart) error {
	part.Lines = slices.Clone(part.Lines)
	s.mu.Lock()
	hold, fail := s.hold, s.fail > 0
	if fail {
		s.fail--
	}
	s.mu.Unlock()
	defer func() { s.wrote <- part }()
	if hold {
		<-ctx.Done()
		return ctx.Err()
	}
	if fail {
		return errors.New("the storage is down")
	}
	s.mu.Lock()
	s.parts = append(s.parts, part)
	s.mu.Unlock()
	return nil
}

// next waits for the next part that a write was given.
func (s *store) next(t *testing.T) domain.LiveLogPart {
	t.Helper()
	select {
	case part := <-s.wrote:
		return part
	case <-time.After(5 * time.Second):
		t.Fatal("no part was written")
		return domain.LiveLogPart{}
	}
}

// none checks that no part is given to a write for a while.
func (s *store) none(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case part := <-s.wrote:
		t.Fatalf("a part was written: %+v", part)
	case <-time.After(d):
	}
}

// metrics counts what a Writer reports.
type metrics struct {
	mu                    sync.Mutex
	written, failed, line int
}

func (m *metrics) LiveLogWritten(lines int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.written++
	m.line += lines
}

func (m *metrics) LiveLogFailed(int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed++
}

func (m *metrics) counts() (written, failed, lines int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.written, m.failed, m.line
}

var target = Target{Tenant: "acme", ActivationID: "a1", Run: "r1", TTL: time.Hour}

func lines(from, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("[info] line %d", from+i)
	}
	return out
}

func write(w *Writer, lines []string) {
	for _, line := range lines {
		w.Write(line)
	}
}

// Lines that reach the size of a part are written at once, in order, under
// the activation and the run, each part from where the one before ended.
func TestAFullPartIsWrittenAtOnce(t *testing.T) {
	s, m := newStore(), &metrics{}
	w := Start(t.Context(), s, target, Options{Lines: 4, Interval: time.Hour, Metrics: m})
	defer w.Close()
	write(w, lines(0, 4))
	part := s.next(t)
	if part.Tenant != "acme" || part.ActivationID != "a1" || part.Run != "r1" || part.TTL != time.Hour || part.First != 0 || !slices.Equal(part.Lines, lines(0, 4)) {
		t.Fatalf("first part = %+v", part)
	}
	write(w, lines(4, 4))
	if part := s.next(t); part.First != 4 || !slices.Equal(part.Lines, lines(4, 4)) {
		t.Fatalf("second part = %+v", part)
	}
	write(w, lines(8, 3))
	s.none(t, 50*time.Millisecond)
	// A part is counted after its write returned.
	w.Close()
	if written, failed, n := m.counts(); written != 2 || failed != 0 || n != 8 {
		t.Fatalf("metrics: %d written, %d failed, %d lines", written, failed, n)
	}
}

// A line that waits is written once the interval since it came is over,
// with those that came after it.
func TestLinesAreWrittenWithinTheInterval(t *testing.T) {
	s := newStore()
	w := Start(t.Context(), s, target, Options{Lines: 64, Interval: 30 * time.Millisecond})
	defer w.Close()
	began := time.Now()
	write(w, lines(0, 2))
	part := s.next(t)
	if took := time.Since(began); took < 30*time.Millisecond {
		t.Fatalf("written after %v, before the interval", took)
	}
	if part.First != 0 || !slices.Equal(part.Lines, lines(0, 2)) {
		t.Fatalf("part = %+v", part)
	}
	write(w, lines(2, 1))
	if part := s.next(t); part.First != 2 || !slices.Equal(part.Lines, lines(2, 1)) {
		t.Fatalf("next part = %+v", part)
	}
}

// A part due right after a write waits for the gap: a function that logs
// fast makes few writes, of larger parts.
func TestWritesAreSpacedByTheGap(t *testing.T) {
	s := newStore()
	w := Start(t.Context(), s, target, Options{Lines: 1, Interval: time.Hour, Gap: 80 * time.Millisecond})
	defer w.Close()
	write(w, lines(0, 1))
	s.next(t)
	wrote := time.Now()
	write(w, lines(1, 3))
	part := s.next(t)
	if took := time.Since(wrote); took < 80*time.Millisecond {
		t.Fatalf("the next part came %v after the first, within the gap", took)
	}
	if part.First != 1 || !slices.Equal(part.Lines, lines(1, 3)) {
		t.Fatalf("next part = %+v", part)
	}
}

// A write that fails does not reach the function: it is counted, and its
// lines are written again with the next part, from the same first line,
// once the interval is over.
func TestAFailedWriteIsCountedAndItsLinesWrittenAgain(t *testing.T) {
	s, m := newStore(), &metrics{}
	s.fail = 1
	w := Start(t.Context(), s, target, Options{Lines: 2, Interval: 30 * time.Millisecond, Metrics: m})
	defer w.Close()
	write(w, lines(0, 2))
	if part := s.next(t); !slices.Equal(part.Lines, lines(0, 2)) {
		t.Fatalf("failed part = %+v", part)
	}
	write(w, lines(2, 1))
	part := s.next(t)
	if part.First != 0 || !slices.Equal(part.Lines, lines(0, 3)) {
		t.Fatalf("part after the failure = %+v", part)
	}
	w.Close()
	if written, failed, n := m.counts(); written != 1 || failed != 1 || n != 3 {
		t.Fatalf("metrics: %d written, %d failed, %d lines", written, failed, n)
	}
}

// The lines past the limit of the log are not written: the log is cut where
// the runtime cut it.
func TestLinesPastTheLimitAreNotWritten(t *testing.T) {
	s := newStore()
	w := Start(t.Context(), s, target, Options{Lines: 3, Interval: 20 * time.Millisecond, MaxBytes: 10})
	defer w.Close()
	write(w, []string{"12345", "67890", "x", ""})
	if part := s.next(t); !slices.Equal(part.Lines, []string{"12345", "67890"}) {
		t.Fatalf("part = %+v", part)
	}
	s.none(t, 60*time.Millisecond)
}

// Close ends a write in progress and returns once the writer stopped; what
// waits is not written, since the log is stored whole at the end. Lines that
// come after Close are dropped.
func TestCloseEndsTheWriterAndWhatItWrites(t *testing.T) {
	s := newStore()
	s.hold = true
	w := Start(t.Context(), s, target, Options{Lines: 1, Interval: time.Hour})
	write(w, lines(0, 1))
	deadline := time.Now().Add(5 * time.Second)
	for w.writing() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	write(w, lines(1, 5))
	done := make(chan struct{})
	go func() { w.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not end the write in progress")
	}
	if part := s.next(t); !slices.Equal(part.Lines, lines(0, 1)) {
		t.Fatalf("held part = %+v", part)
	}
	write(w, lines(6, 1))
	w.Close()
	s.none(t, 30*time.Millisecond)
}

// A Writer that was never started, as a function whose log is not live has,
// takes lines and closes without doing anything.
func TestANilWriterDoesNothing(t *testing.T) {
	var w *Writer
	w.Write("[info] x")
	w.Close()
	if w.Sink() != nil {
		t.Fatal("a nil writer has a sink")
	}
}

// Lines may come from several goroutines at once, as from the standard
// output and the bridge of an interpreter: each is written once.
func TestLinesFromSeveralGoroutinesAreEachWrittenOnce(t *testing.T) {
	s := newStore()
	w := Start(t.Context(), s, target, Options{Lines: 16, Interval: 5 * time.Millisecond, Gap: time.Millisecond})
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() { write(w, lines(g*100, 50)) })
	}
	wg.Wait()
	seen := 0
	for seen < 200 {
		part := s.next(t)
		if part.First != int64(seen) {
			t.Fatalf("part from %d, want %d", part.First, seen)
		}
		seen += len(part.Lines)
	}
	w.Close()
}
