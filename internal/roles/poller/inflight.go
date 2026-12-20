package poller

import (
	"sync"
	"time"
)

// taskInfo is what the poller keeps of an activity it accepted, to answer
// Cadence once the function has run.
type taskInfo struct {
	Tenant     string
	Namespace  string
	TaskToken  string
	TaskHash   string
	BindingKey string
	// Semaphore is the binding's bound of activities in flight, of which
	// the activity holds a slot until it is answered.
	Semaphore chan struct{}
	// OutputCodec is the codec name (per binding) the poller uses to
	// encode the activity completion payload before calling
	// RespondActivityTaskCompleted. Empty means JSON for back-compat.
	OutputCodec string
}

// inflight tracks the activities the poller accepted and has not answered
// yet, by activation ID: the task each one answers, and when it last passed
// a heartbeat on to Cadence. It is safe for concurrent use.
type inflight struct {
	mu         sync.Mutex
	tasks      map[string]taskInfo
	heartbeats map[string]time.Time
}

func newInflight() *inflight {
	return &inflight{tasks: make(map[string]taskInfo), heartbeats: make(map[string]time.Time)}
}

// add tracks an accepted activity.
func (f *inflight) add(activationID string, info taskInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tasks[activationID] = info
}

// take stops tracking an activity and returns its task. It reports false
// when the activity was not tracked, as when it was already answered.
func (f *inflight) take(activationID string) (taskInfo, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.tasks[activationID]
	if ok {
		delete(f.tasks, activationID)
		delete(f.heartbeats, activationID)
	}
	return info, ok
}

// heartbeat returns the task of an activity whose heartbeat may go to
// Cadence at now, and counts it as sent. It reports false for an activity it
// does not track, and for one whose last heartbeat went out less than minGap
// before now.
func (f *inflight) heartbeat(activationID string, now time.Time, minGap time.Duration) (taskInfo, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.tasks[activationID]
	if !ok {
		return taskInfo{}, false
	}
	if last := f.heartbeats[activationID]; !last.IsZero() && now.Sub(last) < minGap {
		return taskInfo{}, false
	}
	f.heartbeats[activationID] = now
	return info, true
}

// count is the number of activities tracked.
func (f *inflight) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.tasks)
}
