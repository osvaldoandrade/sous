package invoker

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

var regexpLag = regexp.MustCompile(`cs_invoker_queue_lag_ms\{topic="cs.invoke"\} (\d+)`)

func measured(t *testing.T, change func(*config.Config)) (*bench, func() string) {
	t.Helper()
	b := newBench(t, change)
	b.exec.metrics = observability.NewMetrics()
	b.exec.exposeCounts()
	return b, func() string {
		w := httptest.NewRecorder()
		b.exec.metrics.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		raw, _ := io.ReadAll(w.Result().Body)
		return string(raw)
	}
}

func hasLine(exposition, line string) bool { return strings.Contains(exposition, line+"\n") }

// What the invoker does shows in its metrics: the runs by outcome, the
// bundles it keeps, the refusals, the retries and the dead letters.
func TestTheInvokerMeasuresWhatItDoes(t *testing.T) {
	b, scrape := measured(t, threeAttempts)
	b.publish("hello", counting("ctr:hello", 0), 1, 1000)
	b.publish("broken", counting("ctr:broken", 99), 1, 1000)
	for range 2 {
		if _, err := b.exec.Invoke(t.Context(), waiting("hello", time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	req := queued("broken")
	for n := 1; n <= 3; n++ {
		b.deliver(req, n)
	}
	b.exec.tenantInflight = newTenantInflight(1)
	b.publish("slow", busy(200), 4, 2000)
	refusedWhileBusy(t, b, "slow", "CS_TENANT_INFLIGHT_LIMIT")

	got := scrape()
	for _, line := range []string{
		`cs_invocations_total{function="hello",namespace="default",runtime="cs-js",status="success",tenant="acme-dev",trigger="http"} 2`,
		`cs_invocations_total{function="broken",namespace="default",runtime="cs-js",status="error",tenant="acme-dev",trigger="api"} 3`,
		`cs_invocation_duration_ms_count{tenant="acme-dev",trigger="http"} 4`,
		// One read of each bundle: three functions.
		`cs_invoker_cold_starts_total{runtime="cs-js"} 3`,
		`cs_invoker_cache_items 3`,
		`cs_invoker_refused_total{reason="tenant"} 1`,
		`cs_invoke_retry_total 2`,
		`cs_invoke_retry_success_total 0`,
		`cs_invoke_dlq_total 1`,
		// Nothing is running any more.
		`cs_invoker_inflight{tenant="acme-dev"} 0`,
	} {
		if !hasLine(got, line) {
			t.Errorf("the metrics have no line %q", line)
		}
	}
	if !strings.Contains(got, "cs_invoker_cache_bytes ") || hasLine(got, "cs_invoker_cache_bytes 0") {
		t.Error("the bytes of the kept bundles are not measured")
	}
	if t.Failed() {
		for _, line := range strings.Split(got, "\n") {
			if strings.HasPrefix(line, "cs_") && !strings.Contains(line, "_bucket") {
				t.Log(line)
			}
		}
	}
}

func TestTicksAndQueueLagAreMeasured(t *testing.T) {
	b, scrape := measured(t, nil)
	b.publish("job", counting("ctr:job", 0), 1, 1000)
	ran := b.schedule("nightly", "job", nil)
	off := b.schedule("off", "job", func(r *domain.Schedule) { r.Enabled = false })
	orphan := b.schedule("orphan", "missing", nil)
	for _, d := range []messaging.Delivery{ran("t1", 1), ran("t2", 1), off("t1", 1), orphan("t1", 1)} {
		if _, err := b.exec.handleScheduleTick(context.Background(), d); err != nil {
			t.Fatal(err)
		}
	}
	b.exec.cfg.Plugins.Messaging.CodeQ.Topics.Invoke = "cs.invoke"
	waited := messaging.Delivery{Envelope: messaging.Envelope{TSMS: time.Now().Add(-2 * time.Second).UnixMilli()}, Number: 1}
	if _, err := b.exec.handleQueued(context.Background(), waited, queued("job")); err != nil {
		t.Fatal(err)
	}
	got := scrape()
	for _, line := range []string{
		`cs_schedule_ticks_total{outcome="ran"} 2`,
		`cs_schedule_ticks_total{outcome="skipped"} 1`,
		`cs_schedule_ticks_total{outcome="failed"} 1`,
	} {
		if !hasLine(got, line) {
			t.Errorf("the metrics have no line %q", line)
		}
	}
	lag := regexpLag.FindStringSubmatch(got)
	if lag == nil || len(lag[1]) != 4 || lag[1][0] != '2' {
		t.Fatalf("the lag of a message that waited two seconds is %v", lag)
	}
}
