package invoker

// exposeCounts serves, as metrics, the counts that the executor keeps itself.
func (e *Executor) exposeCounts() {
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
}
