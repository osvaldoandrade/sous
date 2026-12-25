package observability

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics are the measurements a Sous process exposes at /metrics. One set
// serves every role of the process.
//
// The names and labels are the ones the dashboards, alerts and objectives
// under deploy/observability read; a test keeps the two in line. A nil
// *Metrics measures nothing, so code that takes one needs no checks.
type Metrics struct {
	registry *prometheus.Registry

	invocations        *prometheus.CounterVec
	invocationDuration *prometheus.HistogramVec
	apiRequests        *prometheus.CounterVec
	apiDuration        *prometheus.HistogramVec
	inflight           *prometheus.GaugeVec
	refused            *prometheus.CounterVec
	queueLag           *prometheus.GaugeVec
	coldStarts         *prometheus.CounterVec
	scheduleTicks      *prometheus.CounterVec
	processes          *prometheus.CounterVec
	stopped            *prometheus.CounterVec
	unownedBindings    prometheus.Gauge
	activations        *activationWrites
	liveLogs           *liveLogWrites
	caches             *cacheLookups
	stages             *prometheus.HistogramVec
	// byFunction says that the invocation series carry the namespace and
	// the function (WithFunctionLabels).
	byFunction bool
}

// MetricsOption changes what a set of measurements carries.
type MetricsOption func(*Metrics)

// WithFunctionLabels has cs_invocations_total and
// cs_invocation_duration_seconds carry the namespace and the function of
// each invocation besides its tenant (server.metrics.function_labels). The
// series then grow with the functions of the installation, without bound:
// by default they do not carry them.
func WithFunctionLabels() MetricsOption {
	return func(m *Metrics) { m.byFunction = true }
}

// durationBuckets are the bounds, in seconds, of the histograms of
// durations: dense from a quarter of a millisecond to 25 ms, where a warm
// invocation and the stages of one fall, then a tail to 900 s, the longest a
// function may run. 3 is the bound of the latency objective.
var durationBuckets = []float64{
	0.00025, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.005, 0.0075,
	0.01, 0.015, 0.02, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 3, 10, 30, 60, 300, 900,
}

// NewMetrics returns a set of measurements with a registry of its own.
func NewMetrics(opts ...MetricsOption) *Metrics {
	m := &Metrics{registry: prometheus.NewRegistry()}
	for _, opt := range opts {
		opt(m)
	}
	m.invocations, m.invocationDuration = invocationSeries(m.byFunction)
	m.apiRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cs_api_requests_total",
		Help: "HTTP requests answered by the control plane and the gateway.",
	}, []string{"service", "route", "method", "status"})
	m.apiDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "cs_api_request_duration_seconds",
		Help:    "How long HTTP requests took, in seconds.",
		Buckets: durationBuckets,
	}, []string{"service", "route"})
	m.inflight = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cs_invoker_inflight",
		Help: "Invocations the invoker holds a place for right now.",
	}, []string{"tenant"})
	m.refused = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cs_invoker_refused_total",
		Help: "Invocations with a caller waiting that the invoker refused for lack of room.",
	}, []string{"reason"})
	m.queueLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cs_invoker_queue_lag_seconds",
		Help: "How long the message last taken from a queue had waited there, in seconds.",
	}, []string{"topic"})
	m.coldStarts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cs_invoker_cold_starts_total",
		Help: "Runs that had to read the function's bundle from storage first.",
	}, []string{"runtime"})
	m.scheduleTicks = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cs_schedule_ticks_total",
		Help: "Ticks of schedules taken from the queue, by what became of them.",
	}, []string{"outcome"})
	m.processes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cs_invoker_function_processes_total",
		Help: "Invocations by how they came by their process: kept from an earlier run of the function, a spare one that was ready, or one started on demand.",
	}, []string{"start"})
	m.stopped = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cs_invoker_functions_stopped_total",
		Help: "Invocations whose process ended without an answer, by reason: timeout, canceled, memory, cpu, stack or crash.",
	}, []string{"reason"})
	m.unownedBindings = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cs_cadence_bindings_unowned",
		Help: "Enabled worker bindings that the Cadence poller does not poll because their tenant does not own their domain (cs_cadence_poller.tenant_domains).",
	})
	m.registry.MustRegister(m.invocations, m.invocationDuration, m.apiRequests, m.apiDuration, m.inflight, m.refused, m.queueLag, m.coldStarts, m.scheduleTicks, m.processes, m.stopped, m.unownedBindings)
	m.activations = newActivationWrites()
	m.registry.MustRegister(m.activations.collectors()...)
	m.liveLogs = newLiveLogWrites()
	m.registry.MustRegister(m.liveLogs.collectors()...)
	m.caches = newCacheLookups()
	m.stages = newStageHistogram()
	m.registry.MustRegister(m.caches, m.stages)
	return m
}

// invocationSeries returns the counter and the histogram of the
// invocations, which carry the namespace and the function when byFunction.
func invocationSeries(byFunction bool) (*prometheus.CounterVec, *prometheus.HistogramVec) {
	counted, timed := []string{"tenant", "trigger", "runtime", "status"}, []string{"tenant", "trigger"}
	if byFunction {
		counted = []string{"tenant", "namespace", "function", "trigger", "runtime", "status"}
		timed = []string{"tenant", "namespace", "function", "trigger"}
	}
	return prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cs_invocations_total",
			Help: "Function runs that reached an outcome, by that outcome.",
		}, counted), prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "cs_invocation_duration_seconds",
			Help:    "How long function runs took in their runtime, in seconds.",
			Buckets: durationBuckets,
		}, timed)
}

// Handler serves the measurements in the format Prometheus reads.
func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return promhttp.HandlerFor(prometheus.NewRegistry(), promhttp.HandlerOpts{})
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// Invocation counts a function run that reached an outcome, and how long it
// ran. The namespace and the function are kept only by a set made with
// WithFunctionLabels.
func (m *Metrics) Invocation(tenant, namespace, function, trigger, runtime, status string, took time.Duration) {
	if m == nil {
		return
	}
	if m.byFunction {
		m.invocations.WithLabelValues(tenant, namespace, function, trigger, runtime, status).Inc()
		m.invocationDuration.WithLabelValues(tenant, namespace, function, trigger).Observe(took.Seconds())
		return
	}
	m.invocations.WithLabelValues(tenant, trigger, runtime, status).Inc()
	m.invocationDuration.WithLabelValues(tenant, trigger).Observe(took.Seconds())
}

// stage records how long a stage of an invocation took (see Stages).
func (m *Metrics) stage(stage string, took time.Duration) {
	if m != nil {
		m.stages.WithLabelValues(stage).Observe(took.Seconds())
	}
}

// Admitted counts an invocation in while it holds a place in the invoker. The
// returned function counts it out.
func (m *Metrics) Admitted(tenant string) (left func()) {
	if m == nil {
		return func() {}
	}
	gauge := m.inflight.WithLabelValues(tenant)
	gauge.Inc()
	return gauge.Dec
}

// Refused counts an invocation the invoker had no room for.
func (m *Metrics) Refused(reason string) {
	if m != nil {
		m.refused.WithLabelValues(reason).Inc()
	}
}

// QueueLag records how long the message just taken had waited on its topic.
func (m *Metrics) QueueLag(topic string, waited time.Duration) {
	if m != nil {
		m.queueLag.WithLabelValues(topic).Set(max(waited, 0).Seconds())
	}
}

// ColdStart counts a run whose bundle was not at hand.
func (m *Metrics) ColdStart(runtime string) {
	if m != nil {
		m.coldStarts.WithLabelValues(runtime).Inc()
	}
}

// FunctionProcess counts how an invocation came by the process it ran in:
// "kept" from an earlier run of the same function, "spare" when a fresh one
// was ready, or "on_demand" when the invocation waited for its own to start,
// which an operator answers with more spare processes.
func (m *Metrics) FunctionProcess(start string) {
	if m != nil {
		m.processes.WithLabelValues(start).Inc()
	}
}

// FunctionStopped counts an invocation whose process ended without an
// answer, by the reason.
func (m *Metrics) FunctionStopped(reason string) {
	if m != nil {
		m.stopped.WithLabelValues(reason).Inc()
	}
}

// ScheduleTick counts a tick by its outcome: ran, retry, failed or skipped.
func (m *Metrics) ScheduleTick(outcome string) {
	if m != nil {
		m.scheduleTicks.WithLabelValues(outcome).Inc()
	}
}

// UnownedBindings records how many enabled worker bindings the Cadence
// poller does not poll because their tenant does not own their domain.
func (m *Metrics) UnownedBindings(n int) {
	if m != nil {
		m.unownedBindings.Set(float64(n))
	}
}

// Observe exposes a value that something else keeps: a count that only grows
// when counter is set, a level otherwise.
func (m *Metrics) Observe(name, help string, counter bool, read func() float64) {
	if m == nil {
		return
	}
	if counter {
		m.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, read))
		return
	}
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, read))
}

// Middleware counts and times the requests of a chi router. A request is
// named by the route it matched, not by its path, so that tenants and
// function names do not multiply the series; one that matched no route
// counts under "unmatched".
func (m *Metrics) Middleware(service string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if m == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			started := time.Now()
			recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			// The router fills in the route as it matches the request.
			routing := chi.RouteContext(r.Context())
			defer func() {
				route := "unmatched"
				if routing != nil && routing.RoutePattern() != "" {
					route = routing.RoutePattern()
				}
				m.apiRequests.WithLabelValues(service, route, r.Method, strconv.Itoa(recorder.status)).Inc()
				m.apiDuration.WithLabelValues(service, route).Observe(time.Since(started).Seconds())
			}()
			next.ServeHTTP(recorder, r)
		})
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status  int
	written bool
}

func (r *statusRecorder) WriteHeader(status int) {
	if !r.written {
		r.status, r.written = status, true
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	r.written = true
	return r.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the connection through the
// recorder, for example to move the write deadline of a long request.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// Flush lets handlers that stream keep doing so through the recorder.
func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
