// Package livelog writes the log of an activation while its function runs,
// for a function whose log is live (domain.LogsLive): the lines it logs are
// stored a part at a time, so that a reader that follows the log sees them
// as they come instead of when the activation ends.
//
// The log is stored whole with the final state of the activation all the
// same, by the recorder, with the same lines at the same offsets. The parts
// written while the function runs are a convenience for readers: a part
// that cannot be written fails nothing, and what waits when the function
// returns is left to the record.
package livelog

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Store writes the parts of live logs. persistence.Provider satisfies it.
// It does not keep the lines of a part once it returned.
type Store interface {
	AppendLiveLog(ctx context.Context, part domain.LiveLogPart) error
}

// Metrics count the writes of live logs. *observability.Metrics satisfies
// it.
type Metrics interface {
	// LiveLogWritten is a part of lines lines that was written.
	LiveLogWritten(lines int)
	// LiveLogFailed is a part of lines lines whose write failed; they are
	// written again with the next part.
	LiveLogFailed(lines int)
}

// Target is the log a Writer writes: of which activation and which run of
// it, and how long its lines live.
type Target struct {
	Tenant       string
	ActivationID string
	Run          string
	TTL          time.Duration
}

// The defaults of Options.
//
// A part is written once DefaultLines lines wait, or DefaultInterval after
// the first of them came, whichever is first. The interval is what a person
// who follows a log takes for live: with the half second a reader waits
// between its reads at most, a line shows within about a second. The count
// writes a burst at once, without waiting the interval, in parts of a
// quarter of a row of the storage, which keeps a write small.
//
// A Writer writes one part at a time, and waits DefaultGap after each before
// the next: whatever the function logs, it makes at most about ten writes a
// second, and the parts of a function that logs fast grow instead. The log
// limit bounds what it holds meanwhile.
const (
	DefaultLines        = 64
	DefaultInterval     = 500 * time.Millisecond
	DefaultGap          = 100 * time.Millisecond
	DefaultWriteTimeout = 5 * time.Second
)

// Options are the settings of a Writer. A field left at its zero value takes
// its default.
type Options struct {
	// Lines and Interval say when a part is due.
	Lines    int
	Interval time.Duration
	// Gap is the wait after each write.
	Gap time.Duration
	// MaxBytes is the limit of the log (cs_invoker_pool.limits.max_log_bytes):
	// the first line past it, and every line after it, is not written, as
	// the runtimes cut the log. Zero is no limit.
	MaxBytes int
	// WriteTimeout bounds each write.
	WriteTimeout time.Duration
	// Metrics count the writes; nil counts nothing.
	Metrics Metrics
}

func (o Options) withDefaults() Options {
	if o.Lines <= 0 {
		o.Lines = DefaultLines
	}
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	if o.Gap <= 0 {
		o.Gap = DefaultGap
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = DefaultWriteTimeout
	}
	return o
}

// Writer writes the log of one run of an activation while it runs. Write
// takes the lines and never waits for the storage; a goroutine of the Writer
// writes them, until Close. A nil Writer, the one of a function whose log is
// not live, does nothing.
type Writer struct {
	store  Store
	target Target
	opts   Options

	mu      sync.Mutex
	pending []string
	// since is when the first line of pending came.
	since time.Time
	// next is the offset of the first line of pending.
	next int64
	// used is what the lines taken cost against the limit; past it, full.
	used   int
	capped bool
	closed bool

	// wake says that a line came while none waited, and due that a part's
	// worth of lines waits.
	wake, due chan struct{}
	stop      chan struct{}
	// cancel ends the context of the writes when the Writer is closed.
	cancel  context.CancelFunc
	done    chan struct{}
	stopped sync.Once
	// inFlight counts the writes in progress.
	inFlight atomic.Int32
}

// Start returns a Writer of target that writes to store as opts say. The
// writes carry the values of ctx, and end when the Writer is closed, not
// with ctx.
func Start(ctx context.Context, store Store, target Target, opts Options) *Writer {
	w := &Writer{
		store: store, target: target, opts: opts.withDefaults(),
		wake: make(chan struct{}, 1), due: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
	}
	writes, cancel := context.WithCancel(context.WithoutCancel(ctx))
	w.cancel = cancel
	go w.run(writes)
	return w
}

// Write takes a line of the log, to be written with the next part. It is
// safe for concurrent use, and does nothing once the Writer is closed or the
// log reached its limit.
func (w *Writer) Write(line string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.capped {
		return
	}
	if w.opts.MaxBytes > 0 && w.used+len(line) > w.opts.MaxBytes {
		w.capped = true
		return
	}
	w.used += len(line)
	if len(w.pending) == 0 {
		w.since = time.Now()
		signal(w.wake)
	}
	w.pending = append(w.pending, line)
	if len(w.pending) >= w.opts.Lines {
		signal(w.due)
	}
}

// Sink returns Write, or nil for a nil Writer: what a runtime, or the
// process of a function, hands each line to as the function logs it.
func (w *Writer) Sink() func(line string) {
	if w == nil {
		return nil
	}
	return w.Write
}

// Close stops the Writer: a write in progress ends, the lines that wait are
// dropped, since the log is stored whole at the end, and Close returns once
// the goroutine of the Writer is over.
func (w *Writer) Close() {
	if w == nil {
		return
	}
	w.stopped.Do(func() {
		w.mu.Lock()
		w.closed, w.pending = true, nil
		w.mu.Unlock()
		close(w.stop)
		w.cancel()
	})
	<-w.done
}

// run writes the parts as they fall due, one at a time, until Close, with
// ctx, which Close ends. After a write that failed it waits the whole
// interval before the next attempt, which holds the lines of the failed one.
func (w *Writer) run(ctx context.Context) {
	defer close(w.done)
	retry := false
	for {
		delay, due := w.opts.Interval, w.due
		if retry {
			due = nil
		} else {
			select {
			case <-w.stop:
				return
			case <-w.wake:
			}
			delay = w.untilDue()
		}
		if !w.pause(delay, due) {
			return
		}
		retry = !w.flush(ctx)
		if !w.pause(w.opts.Gap, nil) {
			return
		}
	}
}

// untilDue is how long the lines that wait may wait yet.
func (w *Writer) untilDue() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return max(w.opts.Interval-time.Since(w.since), 0)
}

// pause waits for d, or until early says so, and reports false when the
// Writer was closed meanwhile.
func (w *Writer) pause(d time.Duration, early <-chan struct{}) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-w.stop:
		return false
	case <-early:
	case <-timer.C:
	}
	return true
}

// flush writes the lines that wait as one part, and reports whether it did.
// The lines of a part that failed wait again, before those that came since.
func (w *Writer) flush(ctx context.Context) bool {
	w.mu.Lock()
	lines, first := w.pending, w.next
	w.pending = nil
	drain(w.wake)
	drain(w.due)
	w.mu.Unlock()
	if len(lines) == 0 {
		return true
	}
	w.inFlight.Add(1)
	write, cancel := context.WithTimeout(ctx, w.opts.WriteTimeout)
	err := w.store.AppendLiveLog(write, domain.LiveLogPart{
		Tenant: w.target.Tenant, ActivationID: w.target.ActivationID, Run: w.target.Run,
		First: first, Lines: lines, TTL: w.target.TTL,
	})
	cancel()
	w.inFlight.Add(-1)
	if err == nil {
		w.mu.Lock()
		w.next += int64(len(lines))
		w.mu.Unlock()
		if w.opts.Metrics != nil {
			w.opts.Metrics.LiveLogWritten(len(lines))
		}
		return true
	}
	if ctx.Err() != nil {
		// Close ended the write: nothing failed.
		return false
	}
	if w.opts.Metrics != nil {
		w.opts.Metrics.LiveLogFailed(len(lines))
	}
	w.mu.Lock()
	if !w.closed {
		w.pending = append(lines, w.pending...)
	}
	w.mu.Unlock()
	return false
}

// writing reports how many writes are in progress.
func (w *Writer) writing() int { return int(w.inFlight.Load()) }

// signal and drain set and clear a channel of one slot without waiting.
func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func drain(ch chan struct{}) {
	select {
	case <-ch:
	default:
	}
}
