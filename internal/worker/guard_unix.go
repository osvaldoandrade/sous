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
// before, what the earlier invocations left must not count in favor of the
// next one, and should not count against it (see settle and Arm). Memory the
// function has let go of does not count either: when the process passes the
// limit, the guard has it collect its garbage and looks again, and ends it
// only if it is still past the limit. That is the same promise a runtime with
// a hard heap limit makes, which collects before it gives up.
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

	// collected says that a collection began between invocations, when
	// nothing of an invocation was left to hold on to (settle), and clean
	// is how many bytes the process had allocated when the last one began.
	// Whatever is garbage since was allocated since: what the process
	// allocated after clean bounds it.
	collected bool
	clean     int64
	// lastLimit is the limit of the invocation armed last.
	lastLimit int64
}

// An invocation may be charged with what the process allocated since its
// last collection between invocations, rather than wait for a collection
// before it runs, up to 1/uncollectedShare of its limit and at most
// maxUncollected.
const (
	uncollectedShare = 32
	maxUncollected   = 8 << 20
)

// uncollectedAllowance is how much of what the process allocated since its
// last collection an invocation with limit may be charged with.
func uncollectedAllowance(limit int64) int64 {
	return max(min(limit/uncollectedShare, maxUncollected), 0)
}

// Arm measures the memory the invocation about to run starts from. A process
// that ran the function before held, besides what the platform keeps, the
// garbage of the invocations before, which a collection would free while
// this one runs and which must not be counted in its favor. Collecting it
// here, before every invocation, takes several times as long as a small
// function runs. Instead, the process collects between invocations once the
// garbage may be worth it (settle), and an invocation starts from what the
// process holds less all it allocated since that collection began: that
// takes out every byte of garbage, and charges the invocation with what of
// it the platform still holds, at most uncollectedAllowance of its limit.
// When that is more, or no collection began between invocations, the
// process collects here as before. The first invocation of a process starts
// from what it holds.
func (g *memoryGuard) Arm(limitBytes int64) {
	base, allocated := heldMemory()
	if g.armed {
		uncollected := allocated - g.clean
		if !g.collected || uncollected > uncollectedAllowance(limitBytes) {
			goruntime.GC()
			base, _ = heldMemory()
		} else {
			base -= min(uncollected, base)
		}
	}
	g.armed = true
	g.lastLimit = limitBytes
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

// settle collects the garbage of the process between invocations, once the
// invocation just answered left nothing to hold on to, when what was
// allocated since the last such collection is more than the next invocation
// may be charged with. The caller of the last invocation has its answer, so
// it does not wait for this; the next invocation waits only for what is left
// of it when it comes at once.
func (g *memoryGuard) settle() {
	if !g.armed {
		return
	}
	_, allocated := heldMemory()
	if g.collected && allocated-g.clean <= uncollectedAllowance(g.lastLimit) {
		return
	}
	g.clean, g.collected = allocated, true
	goruntime.GC()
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
	now, _ := heldMemory()
	held = now - g.base.Load()
	if held <= limit {
		return 0, 0
	}
	// Up to twice the limit, part of it may be garbage that a collection
	// frees. Beyond that the collector, which is told the limit, would not
	// have let garbage alone come, and a process this far over is not asked
	// to do more work first.
	if held <= 2*limit {
		goruntime.GC()
		now, _ = heldMemory()
		held = now - g.base.Load()
	}
	if held <= limit {
		return 0, 0
	}
	return held, limit
}

// heldMemory is the memory the Go runtime holds for this process and has in
// use: everything it took from the system, less what it gave back and what
// lies free. allocated is how many bytes the process has allocated on its
// heap since it started, as far as the runtime counted them: what each
// processor allocates from the span it holds is counted when it takes the
// next one.
func heldMemory() (held, allocated int64) {
	samples := []metrics.Sample{
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
		{Name: "/gc/heap/allocs:bytes"},
	}
	metrics.Read(samples)
	return bytesOf(samples[0]) - bytesOf(samples[1]) - bytesOf(samples[2]), bytesOf(samples[3])
}

// bytesOf is the value of a sample of memory, in bytes.
func bytesOf(sample metrics.Sample) int64 {
	n := sample.Value.Uint64()
	if n > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(n)
}
