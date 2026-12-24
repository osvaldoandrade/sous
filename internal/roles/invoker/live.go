package invoker

import (
	"cmp"
	"context"
	"crypto/rand"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/app/invocation/livelog"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// What the writers of live logs write to and report through.
var _ livelog.Metrics = (*observability.Metrics)(nil)

// liveRun is a run whose log is written live.
type liveRun struct {
	domain.LiveLogRun
	writer *livelog.Writer
	// started says that StartLiveLog recorded the run.
	started bool
}

const (
	// liveStartTimeout bounds the write that a function whose log is live
	// waits for before it starts.
	liveStartTimeout = 2 * time.Second
	// liveEndGrace is how long after the deadline of its function a run may
	// still store its end: the function is stopped, the writes of the record
	// take their attempts, and the clocks of two machines differ.
	liveEndGrace = time.Minute
)

// startLiveLog starts the writer of the log of j while its function runs,
// when its version's log is live and its activation is recorded
// (invocation.LiveLogged). Otherwise it returns nil, a writer that does
// nothing, and the default path costs no more than that check.
//
// An activation whose caller waits is on record only once it ended. That it
// runs is written before its function starts, so that a reader the function
// itself tells of the activation finds it. A write that fails fails nothing:
// the activation is then not found until it ended, as without a live log.
func (e *Executor) startLiveLog(ctx context.Context, j *job) *livelog.Writer {
	if !invocation.LiveLogged(j.target.Version.Config, j.recorded) {
		return nil
	}
	j.live = &liveRun{LiveLogRun: domain.LiveLogRun{Activation: j.activation, Run: rand.Text(), TTL: j.ttl}}
	if j.waits {
		j.live.Until = e.deadlineOf(j).Add(liveEndGrace)
		ctx, cancel := context.WithTimeout(ctx, liveStartTimeout)
		err := e.store.StartLiveLog(ctx, j.live.LiveLogRun)
		cancel()
		// A write that was not answered may have happened.
		j.live.started = true
		if err != nil && e.logger != nil {
			e.logger.Warn(ctx, "failed to record that the activation "+j.req.ActivationID+" runs: "+err.Error())
		}
	}
	target := livelog.Target{Tenant: j.req.Tenant, ActivationID: j.req.ActivationID, Run: j.live.Run, TTL: j.ttl}
	j.live.writer = livelog.Start(ctx, e.store, target, e.liveLogs)
	return j.live.writer
}

// deadlineOf is when the function of j is stopped at the latest.
func (e *Executor) deadlineOf(j *job) time.Time {
	if j.req.DeadlineMS > 0 {
		return time.UnixMilli(j.req.DeadlineMS)
	}
	return e.clock().Add(time.Duration(cmp.Or(j.target.Version.Config.TimeoutMS, maxTimeoutMS)) * time.Millisecond)
}

// endLiveLog tells the readers of a run that failed, and stores no end, that
// it is over, instead of leaving them to wait until it must be.
func (e *Executor) endLiveLog(ctx context.Context, j *job) {
	if j.live == nil || !j.live.started {
		return
	}
	run := j.live.LiveLogRun
	e.writeLater(ctx, "end the live log of "+run.Activation.ActivationID, func(ctx context.Context) error {
		return e.store.EndLiveLog(ctx, run)
	})
}

// dropLiveLog returns what removes the lines of the live log of j once its
// whole log is stored, which holds them too: nil without a live log. Lines
// that are not removed, because it failed or the invoker stopped, expire
// with the activation.
func (e *Executor) dropLiveLog(ctx context.Context, j *job) func() {
	if j.live == nil {
		return nil
	}
	tenant, id, run := j.req.Tenant, j.req.ActivationID, j.live.Run
	return func() {
		e.writeLater(ctx, "remove the lines written live of "+id, func(ctx context.Context) error {
			return e.store.DropLiveLog(ctx, tenant, id, run)
		})
	}
}

// writeLater makes a write that nobody waits for, which goes on when ctx
// ends, and logs its failure.
func (e *Executor) writeLater(ctx context.Context, what string, write func(context.Context) error) {
	e.liveWrites.run(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
		defer cancel()
		if err := write(ctx); err != nil && e.logger != nil {
			e.logger.Warn(ctx, "failed to "+what+": "+err.Error())
		}
	})
}

// background runs work that nobody waits for until it is closed.
type background struct {
	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// run starts work, or drops it once the background is closed.
func (b *background) run(work func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.wg.Go(work)
	}
}

// close takes no more work, and returns once the work in progress is done.
func (b *background) close() {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.wg.Wait()
}

// liveSink is what the runtime, or the process of the function, hands each
// line to: the writer, once the secrets of the version are taken out of the
// line, as they are of the log stored at the end (redactSecrets), so that a
// line read while the function runs is the line read afterwards. Nil for a
// nil writer.
func liveSink(w *livelog.Writer, secrets map[string]string) func(line string) {
	if w == nil {
		return nil
	}
	if len(secrets) == 0 {
		return w.Write
	}
	return func(line string) { w.Write(runtime.Redact(line, secrets)) }
}
