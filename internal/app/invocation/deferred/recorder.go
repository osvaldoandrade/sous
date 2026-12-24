// Package deferred holds the recorder of the activations that may be
// written after their callers were answered (invocation.Deferrable): it
// takes their records into a bounded queue and writes them in batches, one
// durable write of the storage for many records, instead of one write that
// each caller waits for.
package deferred

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// Store is the storage of a Recorder: what the durable recorder writes with,
// and the write of many activations at once, which does not keep recs once
// it returned.
type Store interface {
	invocation.ActivationWriter
	RecordActivations(ctx context.Context, recs []domain.FinishedActivation) error
}

// Metrics measure a Recorder. *observability.Metrics satisfies it.
type Metrics interface {
	// ActivationQueue is how many records the recorder holds now.
	ActivationQueue(depth int)
	// ActivationsWritten is a write of records, and how long the oldest of
	// them waited after its caller was answered.
	ActivationsWritten(records int, lag time.Duration)
	// ActivationFallback is a record that was written before its caller was
	// answered although it could have waited, for reason.
	ActivationFallback(reason string)
	// ActivationsFailed are records that were not written.
	ActivationsFailed(records int)
}

// Logger is where a Recorder reports the records it could not write.
// *observability.Logger satisfies it.
type Logger interface {
	Error(ctx context.Context, message string)
}

// The reasons of Metrics.ActivationFallback.
const (
	// FallbackFull is a record that found the queue full.
	FallbackFull = "full"
	// FallbackClosed is a record that came after Close.
	FallbackClosed = "closed"
)

// The defaults of Options.
const (
	// DefaultQueue bounds the records held. One writer takes them a batch at
	// a time, so a full queue is about Queue/Batch writes behind: some 16
	// writes of the storage, about 0.1 s at 7 ms a write.
	DefaultQueue = 1024
	// DefaultQueueBytes bounds the memory the records hold: results and logs
	// may be large.
	DefaultQueueBytes = 32 << 20
	// DefaultBatch is how many records one write takes at most. A record is
	// six rows of CefasDB, or more for a long log, so 64 of them fit the
	// 500 operations of one batch.
	DefaultBatch = 64
	// DefaultBatchBytes keeps a write under the 4 MiB that a message to
	// CefasDB may hold.
	DefaultBatchBytes = 3 << 20
	// DefaultAttempts is how many times a batch is written before its
	// records are given up. The storage tries each write again too.
	DefaultAttempts = 3
	// DefaultBackoff is the wait before the second attempt; it doubles.
	DefaultBackoff = 100 * time.Millisecond
	// DefaultWriteTimeout bounds one write, as the durable recorder's.
	DefaultWriteTimeout = 10 * time.Second
)

// Options are the settings of a Recorder. A field left at its zero value
// takes its default.
type Options struct {
	// Queue and QueueBytes bound the records the recorder holds, and their
	// size. A record that does not fit is written before Finish returns.
	Queue      int
	QueueBytes int
	// Batch and BatchBytes bound one write. A write takes records while it
	// has fewer bytes than BatchBytes, so the last one may take it past.
	Batch      int
	BatchBytes int
	// Attempts is how many times a batch is written before its records are
	// given up, with a wait of Backoff before the second, doubling after.
	Attempts int
	Backoff  time.Duration
	// WriteTimeout bounds each write.
	WriteTimeout time.Duration
	// Metrics measure the recorder; nil measures nothing.
	Metrics Metrics
	// Logger reports what could not be written; nil reports nothing, and
	// the metrics still count it.
	Logger Logger
	// Now is the clock of the lag: time.Now.
	Now func() time.Time
}

// withDefaults returns o with the fields it leaves out set.
func (o Options) withDefaults() Options {
	set := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	set(&o.Queue, DefaultQueue)
	set(&o.QueueBytes, DefaultQueueBytes)
	set(&o.Batch, DefaultBatch)
	set(&o.BatchBytes, DefaultBatchBytes)
	set(&o.Attempts, DefaultAttempts)
	if o.Backoff <= 0 {
		o.Backoff = DefaultBackoff
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = DefaultWriteTimeout
	}
	if o.Metrics == nil {
		o.Metrics = unmeasured{}
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

// Recorder is an invocation.Recorder that writes the records that may wait
// after Finish returned, in batches, and every other record as the durable
// recorder does, before. Its callers must know that a record Finish took may
// not be readable yet: for up to the lag of the queue, which
// Metrics.ActivationsWritten measures. Close writes what it holds.
type Recorder struct {
	store   Store
	durable invocation.DurableRecorder
	opts    Options

	queue chan entry
	// bytes is the size of the records in the queue.
	bytes atomic.Int64

	// gate is held for reading while a record is queued, and for writing by
	// Close, so that no record enters the queue once Close drains it.
	gate   sync.RWMutex
	closed bool

	stop      chan struct{} // closed by Close: write what is held, and end
	done      chan struct{} // closed by the writer when it ended
	closeOnce sync.Once

	// ctx is the context of the writes. Close cancels it when its own
	// context ends before what is held was written.
	ctx    context.Context
	cancel context.CancelFunc

	// The writer's own, reused from batch to batch.
	batch []entry
	recs  []domain.FinishedActivation
}

var _ invocation.Recorder = (*Recorder)(nil)

// entry is a record in the queue.
type entry struct {
	rec    domain.FinishedActivation
	size   int
	queued time.Time
	// written is invocation.Record.Written.
	written func()
}

// New returns a Recorder that writes to store, and starts its writer, which
// runs until Close.
func New(store Store, opts Options) *Recorder {
	opts = opts.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	r := &Recorder{
		store:   store,
		durable: invocation.NewDurableRecorder(store),
		opts:    opts,
		queue:   make(chan entry, opts.Queue),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		ctx:     ctx,
		cancel:  cancel,
		batch:   make([]entry, 0, opts.Batch),
		recs:    make([]domain.FinishedActivation, 0, opts.Batch),
	}
	go r.write()
	return r
}

// Start records that an activation runs, as the durable recorder does.
func (r *Recorder) Start(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	return r.durable.Start(ctx, rec, ttl)
}

// Finish takes a record that may wait (rec.Deferred, and not rec.Started)
// into the queue, and returns; the writer writes it later. Any other record,
// and one that may wait but finds the queue full or the recorder closed, is
// written before Finish returns.
func (r *Recorder) Finish(ctx context.Context, rec invocation.Record) error {
	if rec.Started || !rec.Deferred {
		return r.durable.Finish(ctx, rec)
	}
	if reason := r.enqueue(rec); reason != "" {
		r.opts.Metrics.ActivationFallback(reason)
		return r.durable.Finish(ctx, rec)
	}
	return nil
}

// enqueue puts rec into the queue, or returns why it did not.
func (r *Recorder) enqueue(rec invocation.Record) (fallback string) {
	e := entry{
		rec:    domain.FinishedActivation{Activation: rec.Activation, Logs: rec.Logs, TTL: rec.TTL},
		size:   sizeOf(rec),
		queued: r.opts.Now(),

		written: rec.Stored,
	}
	r.gate.RLock()
	defer r.gate.RUnlock()
	if r.closed {
		return FallbackClosed
	}
	if r.bytes.Add(int64(e.size)) > int64(r.opts.QueueBytes) {
		r.bytes.Add(-int64(e.size))
		return FallbackFull
	}
	select {
	case r.queue <- e:
		r.opts.Metrics.ActivationQueue(len(r.queue))
		return ""
	default:
		r.bytes.Add(-int64(e.size))
		return FallbackFull
	}
}

// Close stops taking records, so that later ones are written before Finish
// returns, and returns once what the recorder holds is written. When ctx
// ends first, the writes stop: the records not written are logged and
// counted as failed, and Close returns ctx's error. Close may be called more
// than once.
func (r *Recorder) Close(ctx context.Context) error {
	r.closeOnce.Do(func() {
		r.gate.Lock()
		r.closed = true
		r.gate.Unlock()
		close(r.stop)
	})
	defer r.cancel()
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		r.cancel()
		<-r.done
		return fmt.Errorf("the activations held were not all written: %w", ctx.Err())
	}
}

// sizeOf estimates the memory a record holds: its result, its error, its
// log, and room for the rest.
func sizeOf(rec invocation.Record) int {
	n := 512
	if res := rec.Activation.Result; res != nil {
		n += len(res.Body)
		for k, v := range res.Headers {
			n += len(k) + len(v)
		}
	}
	if e := rec.Activation.Error; e != nil {
		n += len(e.Type) + len(e.Message) + len(e.Stack)
	}
	for _, line := range rec.Logs {
		n += len(line) + 16
	}
	return n
}

// unmeasured is the Metrics of a recorder that measures nothing.
type unmeasured struct{}

func (unmeasured) ActivationQueue(int)                   {}
func (unmeasured) ActivationsWritten(int, time.Duration) {}
func (unmeasured) ActivationFallback(string)             {}
func (unmeasured) ActivationsFailed(int)                 {}
