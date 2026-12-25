package observability

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/domain"
)

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	raw, _ := io.ReadAll(w.Result().Body)
	return string(raw)
}

func wantLines(t *testing.T, exposition string, lines ...string) {
	t.Helper()
	for _, line := range lines {
		if !strings.Contains(exposition, line+"\n") {
			t.Errorf("the metrics have no line %q in:\n%s", line, grep(exposition, strings.SplitN(line, "{", 2)[0]))
		}
	}
}

func grep(exposition, name string) string {
	var out []string
	for _, line := range strings.Split(exposition, "\n") {
		if strings.HasPrefix(line, name) {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}

func TestInvocationsAreCountedByTheirOutcome(t *testing.T) {
	m := NewMetrics()
	m.Invocation("acme-dev", "default", "pay", "http", "cs-js", "success", 40*time.Millisecond)
	m.Invocation("acme-dev", "default", "pay", "http", "cs-js", "success", 4*time.Second)
	m.Invocation("acme-dev", "default", "pay", "schedule", "cs-js", "error", time.Millisecond)
	m.Invocation("acme-dev", "shop", "ship", "http", "cs-js", "success", time.Millisecond)
	exposition := scrape(t, m)
	wantLines(t, exposition,
		`cs_invocations_total{runtime="cs-js",status="success",tenant="acme-dev",trigger="http"} 3`,
		`cs_invocations_total{runtime="cs-js",status="error",tenant="acme-dev",trigger="schedule"} 1`,
		// The latency objective reads the bucket at 3 s.
		`cs_invocation_duration_seconds_bucket{tenant="acme-dev",trigger="http",le="3"} 2`,
		`cs_invocation_duration_seconds_bucket{tenant="acme-dev",trigger="http",le="+Inf"} 3`,
	)
	// The functions of an installation, which grow without bound, do not
	// multiply the series unless the installation asks for it.
	if strings.Contains(exposition, `function="`) || strings.Contains(exposition, `namespace="`) {
		t.Fatalf("the series carry the functions:\n%s", grep(exposition, "cs_invocation"))
	}
}

// An installation that asks for it counts and times the invocations of each
// function apart.
func TestInvocationsMayBeCountedByFunction(t *testing.T) {
	m := NewMetrics(WithFunctionLabels())
	m.Invocation("acme-dev", "default", "pay", "http", "cs-js", "success", 40*time.Millisecond)
	m.Invocation("acme-dev", "default", "pay", "http", "cs-js", "success", 4*time.Second)
	m.Invocation("acme-dev", "shop", "ship", "http", "cs-js", "error", time.Millisecond)
	wantLines(t, scrape(t, m),
		`cs_invocations_total{function="pay",namespace="default",runtime="cs-js",status="success",tenant="acme-dev",trigger="http"} 2`,
		`cs_invocations_total{function="ship",namespace="shop",runtime="cs-js",status="error",tenant="acme-dev",trigger="http"} 1`,
		`cs_invocation_duration_seconds_bucket{function="pay",namespace="default",tenant="acme-dev",trigger="http",le="3"} 1`,
		`cs_invocation_duration_seconds_count{function="ship",namespace="shop",tenant="acme-dev",trigger="http"} 1`,
	)
}

// Durations are in seconds, in buckets fine enough for what takes less than
// a millisecond, and up to the longest a function may run.
func TestDurationsAreInSecondsDownToAQuarterOfAMillisecond(t *testing.T) {
	m := NewMetrics()
	m.Invocation("acme-dev", "default", "pay", "http", "cs-js", "success", 300*time.Microsecond)
	m.Invocation("acme-dev", "default", "pay", "http", "cs-js", "success", 15*time.Minute)
	exposition := scrape(t, m)
	wantLines(t, exposition,
		`cs_invocation_duration_seconds_bucket{tenant="acme-dev",trigger="http",le="0.00025"} 0`,
		`cs_invocation_duration_seconds_bucket{tenant="acme-dev",trigger="http",le="0.0005"} 1`,
		`cs_invocation_duration_seconds_bucket{tenant="acme-dev",trigger="http",le="900"} 2`,
		`cs_invocation_duration_seconds_sum{tenant="acme-dev",trigger="http"} 900.0003`,
	)
	want := []string{
		"0.00025", "0.0005", "0.00075", "0.001", "0.0015", "0.002", "0.003", "0.004", "0.005", "0.0075",
		"0.01", "0.015", "0.02", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "3", "10", "30", "60", "300", "900", "+Inf",
	}
	var got []string
	for _, match := range regexp.MustCompile(`cs_invocation_duration_seconds_bucket\{tenant="acme-dev",trigger="http",le="([^"]+)"\}`).FindAllStringSubmatch(exposition, -1) {
		got = append(got, match[1])
	}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("the buckets are\n%s\nwant\n%s", strings.Join(got, " "), strings.Join(want, " "))
	}
}

func TestInvokerLevelsAndCounts(t *testing.T) {
	m := NewMetrics()
	left := m.Admitted("acme-dev")
	m.Admitted("acme-dev")
	m.Admitted("globex-dev")
	left()
	m.Refused("tenant")
	m.Refused("tenant")
	m.ColdStart("cs-js")
	m.QueueLag("cs.invoke", 1500*time.Millisecond)
	m.QueueLag("cs.invoke", -time.Second) // clocks differ: never negative
	m.ScheduleTick("ran")
	kept := 3.0
	m.Observe("cs_invoker_cache_items", "kept", false, func() float64 { return kept })
	m.Observe("cs_invoke_retry_total", "retries", true, func() float64 { return 7 })
	wantLines(t, scrape(t, m),
		`cs_invoker_inflight{tenant="acme-dev"} 1`,
		`cs_invoker_inflight{tenant="globex-dev"} 1`,
		`cs_invoker_refused_total{reason="tenant"} 2`,
		`cs_invoker_cold_starts_total{runtime="cs-js"} 1`,
		`cs_invoker_queue_lag_seconds{topic="cs.invoke"} 0`,
		`cs_schedule_ticks_total{outcome="ran"} 1`,
		`cs_invoker_cache_items 3`,
		`cs_invoke_retry_total 7`,
	)
	kept = 5
	wantLines(t, scrape(t, m), `cs_invoker_cache_items 5`)
}

// The Cadence poller says how many enabled worker bindings it does not poll
// because their tenant does not own their domain, as of its last look.
func TestTheBindingsThePollerLeavesOutAreCounted(t *testing.T) {
	m := NewMetrics()
	wantLines(t, scrape(t, m), `cs_cadence_bindings_unowned 0`)
	m.UnownedBindings(2)
	wantLines(t, scrape(t, m), `cs_cadence_bindings_unowned 2`)
	m.UnownedBindings(0)
	wantLines(t, scrape(t, m), `cs_cadence_bindings_unowned 0`)
}

// The writer of the activations whose callers were answered first says how
// many it holds, how long the last ones it wrote had waited, how many it
// writes at once, and how many it did not hold or could not write.
func TestTheWriterOfActivationsIsMeasured(t *testing.T) {
	m := NewMetrics()
	m.ActivationQueue(12)
	m.ActivationsWritten(5, 30*time.Millisecond)
	m.ActivationsWritten(3, 8*time.Millisecond)
	m.ActivationFallback("full")
	m.ActivationFallback("full")
	m.ActivationFallback("closed")
	m.ActivationsFailed(2)
	wantLines(t, scrape(t, m),
		`cs_invoker_activation_queue_depth 12`,
		`cs_invoker_activation_lag_seconds 0.008`,
		`cs_invoker_activation_batches_total 2`,
		`cs_invoker_activation_batch_records_total 8`,
		`cs_invoker_activation_sync_fallbacks_total{reason="full"} 2`,
		`cs_invoker_activation_sync_fallbacks_total{reason="closed"} 1`,
		`cs_invoker_activation_write_failures_total 2`,
	)
}

// The writes of the logs that are live say how many parts and lines were
// written, and how many writes failed.
func TestTheWritesOfLiveLogsAreMeasured(t *testing.T) {
	m := NewMetrics()
	m.LiveLogWritten(64)
	m.LiveLogWritten(3)
	m.LiveLogFailed(5)
	wantLines(t, scrape(t, m),
		`cs_invoker_live_log_writes_total 2`,
		`cs_invoker_live_log_lines_total 67`,
		`cs_invoker_live_log_write_failures_total 1`,
	)
}

// The caches of a process say, by name, how often they found what they were
// asked for, as they count it.
func TestCachesAreMeasuredByName(t *testing.T) {
	m := NewMetrics()
	hits := uint64(3)
	m.Cache("version", func() (uint64, uint64) { return hits, 1 })
	m.Cache("code", func() (uint64, uint64) { return 0, 2 })
	wantLines(t, scrape(t, m),
		`cs_cache_hits_total{cache="version"} 3`,
		`cs_cache_misses_total{cache="version"} 1`,
		`cs_cache_hits_total{cache="code"} 0`,
		`cs_cache_misses_total{cache="code"} 2`,
	)
	hits = 5
	wantLines(t, scrape(t, m), `cs_cache_hits_total{cache="version"} 5`)
}

// Requests are named by the route they matched, so that tenants and function
// names do not multiply the series.
func TestRequestsAreCountedByRouteNotByPath(t *testing.T) {
	m := NewMetrics()
	r := chi.NewRouter()
	r.Use(m.Middleware("control"))
	r.Post("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})
	r.Get("/v1/tenants/{tenant}/activations/{id}", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok")) // no explicit status: 200
	})
	r.Get("/boom", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.WriteHeader(http.StatusOK) // too late: the first status counts
	})
	for _, call := range [][2]string{
		{http.MethodPost, "/v1/tenants/acme-dev/namespaces/default/functions/pay/versions"},
		{http.MethodPost, "/v1/tenants/globex-dev/namespaces/shop/functions/ship/versions"},
		{http.MethodGet, "/v1/tenants/acme-dev/activations/a1"},
		{http.MethodGet, "/boom"},
		{http.MethodGet, "/nothing/here/" + strings.Repeat("x", 40)},
	} {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(call[0], call[1], nil))
	}
	exposition := scrape(t, m)
	wantLines(t, exposition,
		`cs_api_requests_total{method="POST",route="/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions",service="control",status="201"} 2`,
		`cs_api_requests_total{method="GET",route="/v1/tenants/{tenant}/activations/{id}",service="control",status="200"} 1`,
		`cs_api_requests_total{method="GET",route="/boom",service="control",status="500"} 1`,
		`cs_api_requests_total{method="GET",route="unmatched",service="control",status="404"} 1`,
		`cs_api_request_duration_seconds_count{route="/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions",service="control"} 2`,
	)
	if strings.Contains(exposition, "acme-dev") || strings.Contains(exposition, "xxxx") {
		t.Fatal("a tenant or a path that matched nothing became a label")
	}
}

// Code that is handed no metrics measures nothing and still works.
func TestNoMetricsIsNotAnError(t *testing.T) {
	var m *Metrics
	m.Invocation("t", "n", "f", "http", "cs-js", "success", time.Second)
	m.Admitted("t")()
	m.Refused("tenant")
	m.QueueLag("cs.invoke", time.Second)
	m.ColdStart("cs-js")
	m.ScheduleTick("ran")
	m.UnownedBindings(1)
	m.ActivationQueue(1)
	m.ActivationsWritten(1, time.Millisecond)
	m.ActivationFallback("full")
	m.ActivationsFailed(1)
	m.LiveLogWritten(1)
	m.LiveLogFailed(1)
	m.Observe("x", "x", true, func() float64 { return 1 })
	m.Cache("code", func() (uint64, uint64) { return 1, 1 })
	called := false
	handler := m.Middleware("gateway")(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if !called || strings.Contains(scrape(t, m), "cs_") {
		t.Fatalf("handler called: %v; metrics: %q", called, scrape(t, m))
	}
}

// The dashboards, alerts and objectives under deploy/observability read
// metrics by name. Each name they read has to be one a process exposes.
func TestDashboardsReadMetricsThatExist(t *testing.T) {
	m := NewMetrics()
	// What the invoker exposes besides the set itself (see exposeCounts in
	// the invoker role).
	for _, name := range []string{"cs_invoker_cache_items", "cs_invoker_cache_bytes", "cs_invoke_retry_total", "cs_invoke_retry_success_total", "cs_invoke_dlq_total"} {
		m.Observe(name, name, strings.HasSuffix(name, "_total"), func() float64 { return 0 })
	}
	m.Invocation("t", "n", "f", "http", "cs-js", "success", time.Second)
	m.Admitted("t")
	m.Refused("tenant")
	m.QueueLag("cs.invoke", time.Second)
	m.ColdStart("cs-js")
	m.ScheduleTick("ran")
	m.FunctionProcess("kept")
	m.FunctionStopped("memory")
	m.Cache("code", func() (uint64, uint64) { return 1, 1 })
	_, inv := NewStages(m, nil).Begin(context.Background(), domain.InvocationRequest{})
	inv.Add(StageExecute, time.Millisecond)
	inv.End(nil)
	m.Middleware("control")(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	exposed := map[string]bool{}
	for _, line := range strings.Split(scrape(t, m), "\n") {
		if name := regexp.MustCompile(`^cs_[a-z_]+`).FindString(line); name != "" {
			exposed[name] = true
		}
	}

	files, err := filepath.Glob("../../deploy/observability/*")
	if err != nil || len(files) < 4 {
		t.Fatalf("the observability files: %v, %v", files, err)
	}
	read := map[string][]string{}
	for _, file := range files {
		if strings.HasSuffix(file, ".md") {
			continue
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range regexp.MustCompile(`\bcs_[a-z_]+`).FindAllString(string(raw), -1) {
			read[name] = append(read[name], filepath.Base(file))
		}
	}
	var missing []string
	for name, where := range read {
		// The objectives record their own series, and the dashboards carry a
		// version under a name of this form.
		if strings.HasPrefix(name, "cs_slo_") || name == "cs_dashboard_version" {
			continue
		}
		if !exposed[name] {
			missing = append(missing, name+" (in "+where[0]+")")
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("read under deploy/observability but exposed by no process:\n%s", strings.Join(missing, "\n"))
	}
	if len(read) < 8 {
		t.Fatalf("only %d metric names were found under deploy/observability", len(read))
	}
}
