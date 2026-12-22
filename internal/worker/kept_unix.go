//go:build unix

package worker

import (
	"container/list"
	"sync"
	"time"
)

// keptCache holds the processes that ran a function and wait for its next
// invocation, by Job.Function.
//
// Every process is in two lists: that of its function, which hands out the
// one put aside last, and that of all of them, in the order they were put
// aside, whose front is the one that has waited longest. Taking a process,
// putting one aside and making room are each a constant number of steps,
// however many functions have processes waiting.
type keptCache struct {
	// limit is how many processes are kept in all.
	limit int
	// now tells the time a process is put aside at.
	now func() time.Time

	mu         sync.Mutex
	byFunction map[string]*list.List // of *keptEntry, the last put aside at the back
	byAge      list.List             // of *keptEntry, the first put aside at the front
	closed     bool
}

// keptEntry is one process put aside, with its places in both lists.
type keptEntry struct {
	w        *process
	function string
	since    time.Time
	inOwn    *list.Element // in keptCache.byFunction[function]
	inAge    *list.Element // in keptCache.byAge
}

// newKeptCache returns a cache of at most limit processes.
func newKeptCache(limit int, now func() time.Time) *keptCache {
	return &keptCache{limit: limit, now: now, byFunction: map[string]*list.List{}}
}

// put sets w aside for the next invocation of function. When the cache is
// full, the process that has waited longest makes room, and is returned for
// the caller to end. ok is false when the cache was closed: w was not taken.
func (c *keptCache) put(function string, w *process) (evicted *process, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, false
	}
	if c.byAge.Len() >= c.limit {
		evicted = c.removeOldestLocked()
	}
	own := c.byFunction[function]
	if own == nil {
		own = list.New()
		c.byFunction[function] = own
	}
	entry := &keptEntry{w: w, function: function, since: c.now()}
	entry.inOwn = own.PushBack(entry)
	entry.inAge = c.byAge.PushBack(entry)
	return evicted, true
}

// take removes and returns the process put aside last for function, or nil
// when none waits for it. Whether it is still alive is for the caller to
// find out.
func (c *keptCache) take(function string) *process {
	c.mu.Lock()
	defer c.mu.Unlock()
	own := c.byFunction[function]
	if own == nil {
		return nil
	}
	entry, _ := own.Back().Value.(*keptEntry)
	c.removeLocked(entry)
	return entry.w
}

// retire removes and returns the processes put aside before cutoff, and
// those that gone says are gone.
func (c *keptCache) retire(cutoff time.Time, gone func(*process) bool) []*process {
	c.mu.Lock()
	defer c.mu.Unlock()
	var retired []*process
	for e := c.byAge.Front(); e != nil; {
		next := e.Next()
		entry, _ := e.Value.(*keptEntry)
		if entry.since.Before(cutoff) || gone(entry.w) {
			c.removeLocked(entry)
			retired = append(retired, entry.w)
		}
		e = next
	}
	return retired
}

// close removes and returns every process, and has put refuse any more.
func (c *keptCache) close() []*process {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	all := make([]*process, 0, c.byAge.Len())
	for e := c.byAge.Front(); e != nil; e = e.Next() {
		entry, _ := e.Value.(*keptEntry)
		all = append(all, entry.w)
	}
	c.byAge.Init()
	c.byFunction = map[string]*list.List{}
	return all
}

// removeOldestLocked removes and returns the process that has waited
// longest, or nil when none waits.
func (c *keptCache) removeOldestLocked() *process {
	front := c.byAge.Front()
	if front == nil {
		return nil
	}
	entry, _ := front.Value.(*keptEntry)
	c.removeLocked(entry)
	return entry.w
}

// removeLocked takes entry out of both lists.
func (c *keptCache) removeLocked(entry *keptEntry) {
	c.byAge.Remove(entry.inAge)
	own := c.byFunction[entry.function]
	own.Remove(entry.inOwn)
	if own.Len() == 0 {
		delete(c.byFunction, entry.function)
	}
}
