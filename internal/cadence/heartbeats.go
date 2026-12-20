package cadence

import (
	"context"
	"crypto/sha256"
	"sync"
	"time"
)

// HeartbeatRecorder records the heartbeat of an activity in Cadence. Frontend
// is one.
type HeartbeatRecorder interface {
	RecordActivityTaskHeartbeat(ctx context.Context, taskToken, details []byte) (cancelRequested bool, err error)
}

// Heartbeats passes the heartbeats of activities on to Cadence, at most a
// number a second for each task: a heartbeat that comes sooner after the last
// one sent is not sent, and gets the answer the last one got. Any process may
// record the heartbeat of any task, so nothing ties it to the poller that took
// the task. It is safe for concurrent use.
type Heartbeats struct {
	recorder HeartbeatRecorder
	minGap   time.Duration
	now      func() time.Time

	mu     sync.Mutex
	sent   map[[sha256.Size]byte]heartbeatSent
	pruned time.Time
}

// heartbeatSent is the last heartbeat of a task that went to Cadence.
type heartbeatSent struct {
	at              time.Time
	cancelRequested bool
}

// forgetHeartbeatsAfter is how long the last heartbeat of a task is kept: a
// task that sent none for longer either ended, or may send its next at once.
const forgetHeartbeatsAfter = time.Minute

// NewHeartbeats returns the Heartbeats that pass at most perSecond heartbeats
// a second for each task to recorder; perSecond below 1 counts as 1. A nil now
// means time.Now.
func NewHeartbeats(recorder HeartbeatRecorder, perSecond int, now func() time.Time) *Heartbeats {
	if now == nil {
		now = time.Now
	}
	return &Heartbeats{
		recorder: recorder,
		minGap:   time.Second / time.Duration(max(1, perSecond)),
		now:      now,
		sent:     make(map[[sha256.Size]byte]heartbeatSent),
	}
}

// RecordActivityTaskHeartbeat records details as the progress of the activity
// of taskToken, unless the last heartbeat of the task went out too recently.
// It reports whether the workflow requested the cancellation of the activity.
func (h *Heartbeats) RecordActivityTaskHeartbeat(ctx context.Context, taskToken, details []byte) (bool, error) {
	key := sha256.Sum256(taskToken)
	at := h.now()
	if last, recent := h.recent(key, at); recent {
		return last.cancelRequested, nil
	}
	cancelRequested, err := h.recorder.RecordActivityTaskHeartbeat(ctx, taskToken, details)
	if err != nil {
		h.forget(key)
		return false, err
	}
	h.mu.Lock()
	h.sent[key] = heartbeatSent{at: at, cancelRequested: cancelRequested}
	h.mu.Unlock()
	return cancelRequested, nil
}

// recent returns the last heartbeat of a task when it went out less than the
// minimum gap before at. Otherwise it counts at as the time of the next one,
// so that heartbeats that arrive together send one.
func (h *Heartbeats) recent(key [sha256.Size]byte, at time.Time) (heartbeatSent, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.prune(at)
	last, ok := h.sent[key]
	if ok && at.Sub(last.at) < h.minGap {
		return last, true
	}
	h.sent[key] = heartbeatSent{at: at, cancelRequested: last.cancelRequested}
	return heartbeatSent{}, false
}

// forget drops the last heartbeat of a task, so that the next one is sent.
func (h *Heartbeats) forget(key [sha256.Size]byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.sent, key)
}

// prune drops, at most once a minute, the tasks whose last heartbeat is older
// than forgetHeartbeatsAfter. The caller holds mu.
func (h *Heartbeats) prune(at time.Time) {
	if at.Sub(h.pruned) < forgetHeartbeatsAfter {
		return
	}
	h.pruned = at
	for key, last := range h.sent {
		if at.Sub(last.at) > forgetHeartbeatsAfter {
			delete(h.sent, key)
		}
	}
}
