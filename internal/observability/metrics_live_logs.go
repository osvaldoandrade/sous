package observability

import "github.com/prometheus/client_golang/prometheus"

// liveLogWrites measure the writes of the logs of functions whose log is
// live, made while the functions run.
type liveLogWrites struct {
	writes   prometheus.Counter
	lines    prometheus.Counter
	failures prometheus.Counter
}

func newLiveLogWrites() *liveLogWrites {
	return &liveLogWrites{
		writes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cs_invoker_live_log_writes_total",
			Help: "Parts of live logs written while their functions ran.",
		}),
		lines: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cs_invoker_live_log_lines_total",
			Help: "Lines those writes held. Divided by the writes, the size of a part.",
		}),
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cs_invoker_live_log_write_failures_total",
			Help: "Writes of parts of live logs that failed. Their lines are written again with the next part, and the whole log with the activation; the function is not affected.",
		}),
	}
}

func (l *liveLogWrites) collectors() []prometheus.Collector {
	return []prometheus.Collector{l.writes, l.lines, l.failures}
}

// LiveLogWritten counts a part of a live log of lines lines that was
// written.
func (m *Metrics) LiveLogWritten(lines int) {
	if m == nil {
		return
	}
	m.liveLogs.writes.Inc()
	m.liveLogs.lines.Add(float64(lines))
}

// LiveLogFailed counts a write of a part of a live log that failed.
func (m *Metrics) LiveLogFailed(int) {
	if m != nil {
		m.liveLogs.failures.Inc()
	}
}
