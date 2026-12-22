//go:build unix

package worker

import (
	"context"
	"errors"
	"sync"
	"time"
)

// watch ends a process from outside while the invoker serves it, when the
// deadline of its invocation passes or its caller goes away: from a timer
// and from a callback of the context of the caller, so that the invoker
// serves the process on its own goroutine. Once the invoker has the outcome
// (done), the watch does nothing more to the process, which may then be kept
// for another invocation.
type watch struct {
	w *process
	// endCalls ends what the function asks of the platform.
	endCalls context.CancelFunc

	mu sync.Mutex
	// over says that the conversation with the process is over.
	over bool
	// reason is why the watch ended the process, "" while it has not.
	reason string
	// canceled says that the process was told that its caller went away,
	// and grace ends it when it does not answer in time.
	canceled bool
	grace    *time.Timer

	deadline        *time.Timer
	stopWatchingCtx func() bool
}

// watchProcess watches w, which has until timeout to answer, for the caller
// whose context is ctx. endCalls ends the calls the invoker serves for it.
func watchProcess(ctx context.Context, w *process, timeout time.Duration, endCalls context.CancelFunc) *watch {
	wt := &watch{w: w, endCalls: endCalls}
	wt.deadline = time.AfterFunc(timeout, func() { wt.end(StoppedTimeout) })
	wt.stopWatchingCtx = context.AfterFunc(ctx, func() { wt.callerGone(ctx) })
	return wt
}

// end ends the process for reason, unless the conversation is over or the
// process is being ended already.
func (wt *watch) end(reason string) {
	wt.mu.Lock()
	if wt.over || wt.reason != "" {
		wt.mu.Unlock()
		return
	}
	wt.reason = reason
	wt.mu.Unlock()
	wt.w.stop()
	wt.endCalls()
}

// callerGone handles the end of ctx while the function runs. Past its
// deadline, the invocation timed out. When the caller went away, the process
// is told so, and the runtime stops the function and answers with what it
// has; a process that does not answer within cancelGrace is ended.
func (wt *watch) callerGone(ctx context.Context) {
	if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		wt.end(StoppedTimeout)
		return
	}
	wt.mu.Lock()
	defer wt.mu.Unlock()
	if wt.over || wt.reason != "" || wt.canceled {
		return
	}
	wt.canceled = true
	wt.grace = time.AfterFunc(cancelGrace, func() { wt.end(StoppedCanceled) })
	// Sent under the lock, so that it reaches the process before done
	// returns: the word must never reach an invocation the process takes
	// after this one.
	_ = wt.w.send(frameCancel, nil)
}

// done ends the watch once the conversation with the process is over, with
// end, and says why the invocation ended without an answer, or "" when it
// has one: a process told that its caller went away that answered has an
// answer.
func (wt *watch) done(end served) string {
	wt.mu.Lock()
	wt.over = true
	reason, canceled, grace := wt.reason, wt.canceled, wt.grace
	wt.mu.Unlock()
	wt.deadline.Stop()
	wt.stopWatchingCtx()
	if grace != nil {
		grace.Stop()
	}
	if reason == "" && canceled && end.output == nil {
		return StoppedCanceled
	}
	return reason
}
