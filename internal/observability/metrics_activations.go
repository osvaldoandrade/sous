package observability

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// activationWrites measure the writer of the activations whose callers were
// answered before they were recorded (durability async).
type activationWrites struct {
	depth     prometheus.Gauge
	lag       prometheus.Gauge
	batches   prometheus.Counter
	records   prometheus.Counter
	fallbacks *prometheus.CounterVec
	failures  prometheus.Counter
}

func newActivationWrites() *activationWrites {
	return &activationWrites{
		depth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "cs_invoker_activation_queue_depth",
			Help: "Activations whose callers were answered that the invoker holds, not yet written.",
		}),
		lag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "cs_invoker_activation_lag_ms",
			Help: "How long the oldest activation of the last write had waited since its caller was answered, in milliseconds: how long a read may not find it.",
		}),
		batches: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cs_invoker_activation_batches_total",
			Help: "Writes of activations whose callers were answered, each of one or more activations.",
		}),
		records: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cs_invoker_activation_batch_records_total",
			Help: "Activations written by those writes. Divided by the writes, the size of a batch.",
		}),
		fallbacks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cs_invoker_activation_sync_fallbacks_total",
			Help: "Activations of functions with durability async written before their callers were answered: the queue was full, or the invoker was stopping.",
		}, []string{"reason"}),
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cs_invoker_activation_write_failures_total",
			Help: "Activations whose callers were answered that were not written, after their attempts.",
		}),
	}
}

func (a *activationWrites) collectors() []prometheus.Collector {
	return []prometheus.Collector{a.depth, a.lag, a.batches, a.records, a.fallbacks, a.failures}
}

// ActivationQueue records how many activations whose callers were answered
// the invoker holds.
func (m *Metrics) ActivationQueue(depth int) {
	if m != nil {
		m.activations.depth.Set(float64(depth))
	}
}

// ActivationsWritten counts a write of activations whose callers were
// answered, and records how long the oldest of them had waited.
func (m *Metrics) ActivationsWritten(records int, lag time.Duration) {
	if m == nil {
		return
	}
	m.activations.batches.Inc()
	m.activations.records.Add(float64(records))
	m.activations.lag.Set(float64(max(lag, 0).Milliseconds()))
}

// ActivationFallback counts an activation that could have been written after
// its caller was answered and was written before, for reason: full or
// closed.
func (m *Metrics) ActivationFallback(reason string) {
	if m != nil {
		m.activations.fallbacks.WithLabelValues(reason).Inc()
	}
}

// ActivationsFailed counts activations whose callers were answered and that
// were not written.
func (m *Metrics) ActivationsFailed(records int) {
	if m != nil {
		m.activations.failures.Add(float64(records))
	}
}
