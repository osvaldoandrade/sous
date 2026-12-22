package deferred

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

var _ invocation.Recorder = (*Recorder)(nil)

func closed(t *testing.T, r *Recorder) {
	t.Helper()
	if err := r.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// A record that may wait is not written when Finish returns, and is written
// soon after, whole: the activation, its log and how long it lives.
func TestARecordThatMayWaitIsWrittenAfterFinish(t *testing.T) {
	s := newStore()
	s.gate = make(chan struct{})
	m := newMetrics()
	r := New(s, Options{Metrics: m})
	defer closed(t, r)

	rec := record("a1")
	finish(t, r, rec)
	s.waitEntered(t, 1)
	if s.has("a1") {
		t.Fatal("the record was written before Finish returned")
	}
	close(s.gate)
	eventually(t, "written", func() bool { return s.has("a1") })
	s.mu.Lock()
	got := s.written["a1"]
	s.mu.Unlock()
	if got.Activation.Status != "success" || !slices.Equal(got.Logs, rec.Logs) || got.TTL != time.Hour {
		t.Fatalf("written %+v", got)
	}
	if len(s.aloneIDs()) != 0 {
		t.Fatalf("written one at a time: %v", s.aloneIDs())
	}
	eventually(t, "measured", func() bool { written, _, _ := m.snapshot(); return written == 1 })
}

// What may not wait is written before Finish returns, as the durable
// recorder writes it: the record of an activation that was not started in one
// write, and the final state and log of one that was in two. Start is the
// durable recorder's.
func TestWhatMayNotWaitIsWrittenBeforeFinishReturns(t *testing.T) {
	s := newStore()
	r := New(s, Options{})
	defer closed(t, r)
	now := record("now")
	now.Deferred = false
	finish(t, r, now)
	started := record("started")
	started.Started = true // queued work: a redelivery must find it
	finish(t, r, started)
	if ok, err := r.Start(context.Background(), domain.Activation{ActivationID: "q"}, time.Hour); err != nil || !ok {
		t.Fatalf("Start = %v, %v", ok, err)
	}
	s.mu.Lock()
	calls := strings.Join(s.calls, ",")
	s.mu.Unlock()
	if calls != "record,complete,logs,start" {
		t.Fatalf("writes before Finish returned: %s", calls)
	}
	if !s.has("now") {
		t.Fatal("the record that may not wait is not written")
	}
}

// Records that arrive while a write is under way go together in the next
// write, as many as a batch holds.
func TestRecordsThatArriveDuringAWriteGoTogether(t *testing.T) {
	s := newStore()
	s.gate = make(chan struct{})
	r := New(s, Options{Batch: 4})
	defer closed(t, r)
	finish(t, r, record("first"))
	s.waitEntered(t, 1)
	for _, id := range named("then", 10) {
		finish(t, r, record(id))
	}
	close(s.gate)
	eventually(t, "all written", func() bool { return s.count() == 11 })
	if sizes := s.batchSizes(); !slices.Equal(sizes, []int{1, 4, 4, 2}) {
		t.Fatalf("batches of %v, want [1 4 4 2]", sizes)
	}
}

// A batch also holds no more bytes than it may, but for the record that
// takes it past them.
func TestABatchHoldsSoManyBytes(t *testing.T) {
	s := newStore()
	s.gate = make(chan struct{})
	r := New(s, Options{BatchBytes: 3000})
	defer closed(t, r)
	finish(t, r, record("first"))
	s.waitEntered(t, 1)
	for _, id := range named("big", 4) {
		rec := record(id)
		rec.Logs = []string{strings.Repeat("x", 1000)}
		finish(t, r, rec)
	}
	close(s.gate)
	eventually(t, "all written", func() bool { return s.count() == 5 })
	if sizes := s.batchSizes(); !slices.Equal(sizes, []int{1, 2, 2}) {
		t.Fatalf("batches of %v, want [1 2 2]", sizes)
	}
}

// When the queue holds as many records, or as many bytes, as it may, the next
// record is written before Finish returns, and that is counted.
func TestAFullQueueWritesBeforeFinishReturns(t *testing.T) {
	for _, tt := range []struct {
		name string
		opts Options
		big  bool
	}{
		{"by records", Options{Queue: 2}, false},
		{"by bytes", Options{QueueBytes: 4500}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newStore()
			s.gate = make(chan struct{})
			m := newMetrics()
			tt.opts.Metrics = m
			r := New(s, tt.opts)
			finish(t, r, record("in-flight"))
			s.waitEntered(t, 1)
			for _, id := range []string{"queued-1", "queued-2", "over"} {
				rec := record(id)
				if tt.big {
					rec.Logs = []string{strings.Repeat("x", 1500)}
				}
				finish(t, r, rec)
			}
			if !s.has("over") || slices.Contains(s.aloneIDs(), "queued-1") || slices.Contains(s.aloneIDs(), "queued-2") {
				t.Fatalf("written before Finish returned: %v", s.aloneIDs())
			}
			if _, fallbacks, _ := m.snapshot(); fallbacks[FallbackFull] != 1 {
				t.Fatalf("fallbacks %v", fallbacks)
			}
			close(s.gate)
			closed(t, r)
			if s.count() != 4 {
				t.Fatalf("%d records written, want 4", s.count())
			}
		})
	}
}

// Close writes what the recorder holds before it returns. Later records are
// written before Finish returns.
func TestCloseWritesWhatIsHeld(t *testing.T) {
	s := newStore()
	s.sleep = 5 * time.Millisecond
	m := newMetrics()
	r := New(s, Options{Batch: 3, Metrics: m})
	for _, id := range named("held", 10) {
		finish(t, r, record(id))
	}
	closed(t, r)
	if s.count() != 10 {
		t.Fatalf("%d of 10 records written when Close returned", s.count())
	}
	finish(t, r, record("after"))
	if !s.has("after") {
		t.Fatal("a record after Close was not written before Finish returned")
	}
	if _, fallbacks, _ := m.snapshot(); fallbacks[FallbackClosed] != 1 {
		t.Fatalf("fallbacks %v", fallbacks)
	}
	// Closing again changes nothing.
	closed(t, r)
}

// Close gives up when its context ends: what was not written is logged and
// counted, never dropped unseen.
func TestCloseGivesUpAtItsDeadline(t *testing.T) {
	s := newStore()
	s.gate = make(chan struct{}) // never opens
	m := newMetrics()
	l := &logger{}
	r := New(s, Options{Metrics: m, Logger: l})
	for _, id := range named("stuck", 3) {
		finish(t, r, record(id))
	}
	s.waitEntered(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := r.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close = %v", err)
	}
	if _, _, failed := m.snapshot(); failed != 3 {
		t.Fatalf("%d records counted as not written, want 3", failed)
	}
	if text := l.text(); !strings.Contains(text, "stuck-0") || !strings.Contains(text, "stuck-2") {
		t.Fatalf("log: %s", text)
	}
}

// A write that fails is tried again, and succeeds then.
func TestAFailedWriteIsTriedAgain(t *testing.T) {
	s := newStore()
	failures := 2
	var mu sync.Mutex
	s.fail = func([]domain.FinishedActivation) error {
		mu.Lock()
		defer mu.Unlock()
		if failures > 0 {
			failures--
			return cserrors.New(cserrors.CSStorageUnavailable, "for a moment")
		}
		return nil
	}
	m := newMetrics()
	r := New(s, Options{Attempts: 3, Backoff: time.Millisecond, Metrics: m})
	finish(t, r, record("again"))
	closed(t, r)
	if !s.has("again") {
		t.Fatal("not written")
	}
	if _, _, failed := m.snapshot(); failed != 0 {
		t.Fatalf("%d counted as failed", failed)
	}
}

// A batch that cannot be written after its attempts is logged and counted.
// When the storage is unavailable the records are not tried one by one.
func TestABatchThatCannotBeWrittenIsCounted(t *testing.T) {
	s := newStore()
	s.gate = make(chan struct{})
	s.fail = func([]domain.FinishedActivation) error {
		return cserrors.Wrap(cserrors.CSStorageUnavailable, "failed to write activations", errDown)
	}
	m, l := newMetrics(), &logger{}
	r := New(s, Options{Attempts: 2, Backoff: time.Millisecond, Metrics: m, Logger: l})
	finish(t, r, record("lost-0"))
	s.waitEntered(t, 1)
	finish(t, r, record("lost-1"))
	finish(t, r, record("lost-2"))
	close(s.gate)
	closed(t, r)
	if _, _, failed := m.snapshot(); failed != 3 || s.count() != 0 {
		t.Fatalf("%d counted as failed, %d written", failed, s.count())
	}
	if text := l.text(); !strings.Contains(text, "lost-1") || !strings.Contains(text, errDown.Error()) {
		t.Fatalf("log: %s", text)
	}
}

// One record that cannot be written does not take the others of its batch
// with it: after the attempts, each is written alone.
func TestOneRecordThatCannotBeWrittenFailsAlone(t *testing.T) {
	s := newStore()
	s.gate = make(chan struct{})
	s.fail = func(recs []domain.FinishedActivation) error {
		if slices.Contains(ids(recs), "poison") {
			return cserrors.New(cserrors.CSStorageWriteFailed, "a record of 9 MB exceeds what CefasDB stores")
		}
		return nil
	}
	m, l := newMetrics(), &logger{}
	r := New(s, Options{Attempts: 2, Backoff: time.Millisecond, Metrics: m, Logger: l})
	finish(t, r, record("first"))
	s.waitEntered(t, 1)
	for _, id := range []string{"good-1", "poison", "good-2"} {
		finish(t, r, record(id))
	}
	close(s.gate)
	closed(t, r)
	if !s.has("first") || !s.has("good-1") || !s.has("good-2") || s.has("poison") {
		t.Fatalf("written: %v", s.batches)
	}
	if _, _, failed := m.snapshot(); failed != 1 || !strings.Contains(l.text(), "poison") {
		t.Fatalf("%d counted as failed; log: %s", failed, l.text())
	}
}

// The recorder says how many records it holds, and for each write how many
// it wrote and how long the oldest of them waited.
func TestTheRecorderIsMeasured(t *testing.T) {
	s := newStore()
	s.gate = make(chan struct{})
	m := newMetrics()
	clock := time.UnixMilli(1_000_000)
	var mu sync.Mutex
	now := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return clock
	}
	r := New(s, Options{Metrics: m, Now: now})
	finish(t, r, record("first"))
	s.waitEntered(t, 1)
	finish(t, r, record("second"))
	finish(t, r, record("third"))
	mu.Lock()
	clock = clock.Add(40 * time.Millisecond)
	mu.Unlock()
	close(s.gate)
	closed(t, r)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !slices.Equal(m.written, []int{1, 2}) || m.lags[1] != 40*time.Millisecond {
		t.Fatalf("written %v after %v", m.written, m.lags)
	}
	if !slices.Contains(m.depths, 2) || m.depths[len(m.depths)-1] != 0 {
		t.Fatalf("depths %v", m.depths)
	}
}

// Many callers at once: every record is written once, while the recorder
// runs and as it closes.
func TestManyCallersAtOnce(t *testing.T) {
	s := newStore()
	s.sleep = time.Millisecond
	m := newMetrics()
	r := New(s, Options{Queue: 64, Batch: 16, Metrics: m})
	var wg sync.WaitGroup
	for c := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, id := range named(strings.Repeat("c", c+1), 50) {
				if err := r.Finish(context.Background(), record(id)); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	closed(t, r)
	written, fallbacks, failed := m.snapshot()
	if s.count() != 800 || written+fallbacks[FallbackFull] != 800 || failed != 0 {
		t.Fatalf("%d on record; %d written later, fallbacks %v, %d failed", s.count(), written, fallbacks, failed)
	}
}
