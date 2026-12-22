//go:build unix

package worker

import (
	"fmt"
	"math"
	"os"
	goruntime "runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"
)

// memoryCheckInterval is how often a process that runs a function looks at
// its own memory. It bounds how far a function gets past its limit before
// the process ends: what it can allocate and fill in this time.
const memoryCheckInterval = 2 * time.Millisecond

// memoryGuard ends the process when the function makes it hold more memory
// than the function may use.
//
// The measure is what the process holds beyond what it held when the
// invocation began: the runtime itself, the bundle and the request, which is
// the platform's and not the function's. In a process that ran the function
// before, what the earlier invocations left is collected first, so that it
// counts neither against the next one nor in its favor. Memory the function
// has let go of does not count either: when the process passes the limit, the
// guard has it collect its garbage and looks again, and ends it only if it is
// still past the limit. That is the same promise a runtime with a hard heap
// limit makes, which collects before it gives up.
//
// The limit is kept here, by the process itself, and not by the operating
// system. A limit on the size of the process's data (RLIMIT_DATA) was tried
// and does not hold a Go process to anything exact: the kernel does not
// refuse memory the runtime had set aside addresses for, and when it does
// refuse something the runtime dies in whatever it was doing, the collector
// included, so that the same function ended in different ways from one run
// to the next. The code of a function cannot reach the guard: it runs in an
// interpreter inside this process and has no way to its goroutines.
type memoryGuard struct {
	once  sync.Once
	armed bool // armed before, for an earlier invocation
	// base and limit are what the watcher measures against.
	base, limit atomic.Int64
}

func (g *memoryGuard) Arm(limitBytes int64) {
	if g.armed {
		goruntime.GC()
	}
	g.armed = true
	base := heldMemory()
	g.base.Store(base)
	g.limit.Store(limitBytes)
	// The collector works harder as the process nears the limit, so that a
	// function is not carried past it by garbage alone.
	debug.SetMemoryLimit(base + limitBytes - limitBytes/10)
	g.once.Do(func() { go g.watch() })
}

// disarm stops measuring until the next Arm. Between invocations the memory
// of the process is the platform's: the next request is read and decoded
// before the function runs again.
func (g *memoryGuard) disarm() {
	g.limit.Store(0)
	debug.SetMemoryLimit(math.MaxInt64)
}

// watch ends the process once the function holds more than its limit. It
// runs as long as the process does.
func (g *memoryGuard) watch() {
	for range time.Tick(memoryCheckInterval) {
		if held, limit := g.over(); held > 0 {
			fmt.Fprintf(os.Stderr, "worker: the function holds %d MB, over its limit of %d MB\n", held>>20, limit>>20)
			os.Exit(exitMemory)
		}
	}
}

// over returns what the function holds and its limit when it holds more,
// and zeros when it does not or no invocation runs.
func (g *memoryGuard) over() (held, limit int64) {
	limit = g.limit.Load()
	if limit <= 0 {
		return 0, 0 // no invocation runs
	}
	held = heldMemory() - g.base.Load()
	if held <= limit {
		return 0, 0
	}
	// Up to twice the limit, part of it may be garbage that a collection
	// frees. Beyond that the collector, which is told the limit, would not
	// have let garbage alone come, and a process this far over is not asked
	// to do more work first.
	if held <= 2*limit {
		goruntime.GC()
		held = heldMemory() - g.base.Load()
	}
	if held <= limit {
		return 0, 0
	}
	return held, limit
}

// heldMemory is the memory the Go runtime holds for this process and has in
// use: everything it took from the system, less what it gave back and what
// lies free.
func heldMemory() int64 {
	samples := []metrics.Sample{
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
	}
	metrics.Read(samples)
	return bytesOf(samples[0]) - bytesOf(samples[1]) - bytesOf(samples[2])
}

// bytesOf is the value of a sample of memory, in bytes.
func bytesOf(sample metrics.Sample) int64 {
	n := sample.Value.Uint64()
	if n > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(n)
}
