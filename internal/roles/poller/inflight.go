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
// yet, by activation ID: the task each one answers, and the slots its
// deliveries hold. It is safe for concurrent use.
type inflight struct {
	mu    sync.Mutex
	tasks map[string]*tracked
}

// tracked is an activity in flight. Cadence may deliver the same task again
// while it runs; each delivery took a slot of its own, and gives it back when
// its invocation ends, but only the first to end answers Cadence.
type tracked struct {
	info     taskInfo
	slots    []chan struct{}
	answered bool
}

func newInflight() *inflight {
	return &inflight{tasks: make(map[string]*tracked)}
}

// add tracks a delivery of an accepted activity, with the slot it holds in
// info.Semaphore.
func (f *inflight) add(activationID string, info taskInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if t, ok := f.tasks[activationID]; ok {
		t.slots = append(t.slots, info.Semaphore)
		return
	}
	f.tasks[activationID] = &tracked{info: info, slots: []chan struct{}{info.Semaphore}}
}

// take stops tracking one delivery of an activity. It returns the task, with
// the slot of the delivery in its Semaphore, and whether the delivery answers
// Cadence: the first to end does, the others only give back their slot. It
// reports false when no delivery is tracked, as when all were answered.
func (f *inflight) take(activationID string) (info taskInfo, answer, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.tasks[activationID]
	if !ok {
		return taskInfo{}, false, false
	}
	info = t.info
	info.Semaphore, t.slots = t.slots[0], t.slots[1:]
	answer, t.answered = !t.answered, true
	if len(t.slots) == 0 {
		delete(f.tasks, activationID)
	}
	return info, answer, true
}

// count is the number of activities tracked.
func (f *inflight) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.tasks)
}
