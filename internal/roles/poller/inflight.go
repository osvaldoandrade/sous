package poller

import "sync"

// taskInfo is what the poller keeps of an activity it accepted, to answer
// Cadence once the function has run.
type taskInfo struct {
	// TaskToken is the token Cadence handed the activity with.
	TaskToken []byte
	// Semaphore is the binding's bound of activities in flight, of which
	// the activity holds a slot until it is answered.
	Semaphore chan struct{}
	// OutputCodec is the codec name (per binding) the poller uses to
	// encode the activity completion payload before calling
	// RespondActivityTaskCompleted. Empty means JSON for back-compat.
	OutputCodec string
}

// inflight tracks the activities the poller accepted and has not answered
// yet, by activation ID: the task each one answers. It is safe for
// concurrent use.
type inflight struct {
	mu    sync.Mutex
	tasks map[string]taskInfo
}

func newInflight() *inflight {
	return &inflight{tasks: make(map[string]taskInfo)}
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
	}
	return info, ok
}

// count is the number of activities tracked.
func (f *inflight) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.tasks)
}
