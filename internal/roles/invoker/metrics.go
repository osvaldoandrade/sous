package invoker

import (
	"sync/atomic"

	"github.com/osvaldoandrade/sous/internal/runtime"
)

// codeLookups counts the lookups of the compiled code of functions that the
// runtimes made, in this process or in the processes of functions, as their
// outcomes report them (runtime.Timing).
type codeLookups struct{ hits, misses atomic.Uint64 }

// count adds the lookups of one invocation.
func (c *codeLookups) count(t runtime.Timing) {
	c.hits.Add(uint64(max(t.CodeHits, 0)))
	c.misses.Add(uint64(max(t.CodeMisses, 0)))
}

func (c *codeLookups) lookups() (hits, misses uint64) {
	return c.hits.Load(), c.misses.Load()
}

// exposeCounts serves, as metrics, the counts that the executor keeps itself.
func (e *Executor) exposeCounts() {
	e.metrics.Cache("bundle", e.bundles.lookups)
	e.metrics.Cache("code", e.code.lookups)
	e.metrics.Observe("cs_invoker_cache_items", "Bundles the invoker keeps at hand.", false, func() float64 {
		items, _ := e.bundles.size()
		return float64(items)
	})
	e.metrics.Observe("cs_invoker_cache_bytes", "Bytes of the bundles the invoker keeps at hand.", false, func() float64 {
		_, bytes := e.bundles.size()
		return float64(bytes)
	})
	e.metrics.Observe("cs_invoke_retry_total", "Failed attempts of queued work that will be repeated.", true, func() float64 {
		return float64(e.retryMetrics.retry.Load())
	})
	e.metrics.Observe("cs_invoke_retry_success_total", "Queued work that succeeded after a failed attempt.", true, func() float64 {
		return float64(e.retryMetrics.retrySuccess.Load())
	})
	e.metrics.Observe("cs_invoke_dlq_total", "Queued work that failed for good and was dead-lettered.", true, func() float64 {
		return float64(e.retryMetrics.dlq.Load())
	})
	e.metrics.Observe("cs_python_isolation_available", "1 when the cs-python interpreters of this invoker run in Linux namespaces of their own, as tried at start; 0 when they do not.", false, e.pythonIsolated)
}
