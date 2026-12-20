package activations

import "sync"

// Watcher tells when an activation reaches its final state in this process.
type Watcher interface {
	// Watch returns a channel that is closed when the activation finishes
	// here, and the function that ends the watch, which the caller calls
	// once it no longer waits.
	Watch(tenant, activationID string) (<-chan struct{}, func())
}

// Hub is the Watcher of a process whose invoker tells it, with Finished, of
// each activation that reached its final state. Its zero value is ready to
// use, and a nil Hub tells nobody of anything.
type Hub struct {
	mu       sync.Mutex
	watchers map[watched]map[chan struct{}]struct{}
}

// watched names an activation that somebody waits for.
type watched struct{ tenant, activationID string }

var _ Watcher = (*Hub)(nil)

// Watch returns a channel that Finished closes for the activation.
func (h *Hub) Watch(tenant, activationID string) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	if h == nil {
		return ch, func() {}
	}
	key := watched{tenant, activationID}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.watchers == nil {
		h.watchers = map[watched]map[chan struct{}]struct{}{}
	}
	if h.watchers[key] == nil {
		h.watchers[key] = map[chan struct{}]struct{}{}
	}
	h.watchers[key][ch] = struct{}{}
	return ch, func() { h.stop(key, ch) }
}

// stop ends a watch that Finished has not ended.
func (h *Hub) stop(key watched, ch chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.watchers[key], ch)
	if len(h.watchers[key]) == 0 {
		delete(h.watchers, key)
	}
}

// Finished tells whoever watches the activation that its final state is on
// record.
func (h *Hub) Finished(tenant, activationID string) {
	if h == nil {
		return
	}
	key := watched{tenant, activationID}
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.watchers[key] {
		close(ch)
	}
	delete(h.watchers, key)
}
