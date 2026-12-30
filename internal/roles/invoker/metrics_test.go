package invoker

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

var regexpLag = regexp.MustCompile(`cs_invoker_queue_lag_seconds\{topic="cs.invoke"\} ([0-9.e+-]+)`)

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
	b.shareTenants(1)
	b.publish("slow", busy(200), 4, 2000)
	refusedWhileBusy(t, b, "slow", "CS_TENANT_INFLIGHT_LIMIT")

	got := scrape()
	for _, line := range []string{
		// Two of hello and two of slow: the series are not by function.
		`cs_invocations_total{runtime="cs-js",status="success",tenant="acme-dev",trigger="http"} 4`,
		`cs_invocations_total{runtime="cs-js",status="error",tenant="acme-dev",trigger="api"} 3`,
		`cs_invocation_duration_seconds_count{tenant="acme-dev",trigger="http"} 4`,
		// One read of each bundle: three functions.
		`cs_invoker_cold_starts_total{runtime="cs-js"} 3`,
		`cs_invoker_cache_items 3`,
		// The bundles and the compiled code of three functions, each read
		// and compiled once and found again by the five runs after.
		`cs_cache_misses_total{cache="bundle"} 3`,
		`cs_cache_hits_total{cache="bundle"} 5`,
		`cs_cache_misses_total{cache="code"} 3`,
		`cs_cache_hits_total{cache="code"} 5`,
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
	if lag == nil {
		t.Fatalf("the metrics have no lag of cs.invoke:\n%s", got)
	}
	if waited, err := strconv.ParseFloat(lag[1], 64); err != nil || waited < 2 || waited >= 3 {
		t.Fatalf("the lag of a message that waited two seconds is %q seconds", lag[1])
	}

	// A message that went back to wait for room comes again as the same
	// delivery. The time it then spent on the queue is not lag: the invoker
	// took it in time and had no room for it.
	back := messaging.Delivery{Envelope: messaging.Envelope{TSMS: time.Now().Add(-time.Minute).UnixMilli()}, Number: 1, Deferrals: 3}
	if _, err := b.exec.handleQueued(context.Background(), back, queued("job")); err != nil {
		t.Fatal(err)
	}
	lag = regexpLag.FindStringSubmatch(scrape())
	if waited, err := strconv.ParseFloat(lag[1], 64); err != nil || waited >= 3 {
		t.Fatalf("a message that waited for room moved the lag to %q seconds", lag[1])
	}
}

// A tick that goes back to the queue for want of room counts among the ticks
// that were returned, like one that will be retried.
func TestATickWithoutRoomCountsAsReturned(t *testing.T) {
	b, scrape := measured(t, nil)
	b.shareTenants(1)
	b.publish("job", counting("ctr:job", 0), 1, 1000)
	tick := b.schedule("nightly", "job", nil)
	defer noRoom["the tenant runs its share"](b)()
	if outcome := b.tick(tick("t1", 1)); outcome.Defer <= 0 {
		t.Fatalf("the tick without room = %+v", outcome)
	}
	if got := scrape(); !hasLine(got, `cs_schedule_ticks_total{outcome="retry"} 1`) {
		t.Errorf("the metrics do not count the tick that went back:\n%s", got)
	}
}

// Where the time of an invocation goes shows stage by stage. Inside the
// invoker nothing is handed over; in a process of its own, the hand-over is
// timed too.
func TestTheStagesOfAnInvocationAreMeasured(t *testing.T) {
	for _, apart := range []bool{false, true} {
		b, scrape := measured(t, nil)
		if apart {
			b.inProcesses()
		}
		b.exec.stages = observability.NewStages(b.exec.metrics, nil)
		b.publish("hello", counting("ctr:hello", 0), 1, 1000)
		for range 2 {
			if _, err := b.exec.Invoke(t.Context(), waiting("hello", 5*time.Second)); err != nil {
				t.Fatal(err)
			}
		}
		got := scrape()
		for _, stage := range []string{"admission", "resolve", "code", "prepare", "compile", "execute", "record"} {
			if line := `cs_invocation_stage_seconds_count{stage="` + stage + `"} 2`; !hasLine(got, line) {
				t.Errorf("in a process of its own %v: the metrics have no line %s", apart, line)
			}
		}
		handedOver := strings.Contains(got, `cs_invocation_stage_seconds_count{stage="handover"} 2`)
		if handedOver != apart {
			t.Errorf("in a process of its own %v: the hand-over was timed %v", apart, handedOver)
		}
	}
}
