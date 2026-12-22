package invoker

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"testing"

	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/worker"
)

// BenchmarkWarmCallStages measures a warm synchronous call, with a store
// that answers at once, inside the invoker and in a process kept for the
// function, and reports the mean time of each stage of the invoker
// (cs_invocation_stage_seconds) per call.
func BenchmarkWarmCallStages(b *testing.B) {
	for _, apart := range []bool{false, true} {
		name := "in-invoker"
		if apart {
			name = "kept-process"
		}
		b.Run(name, func(b *testing.B) {
			w := newWarmCall(b, 0)
			executor := w.executor
			if apart {
				pool, err := worker.New(worker.Config{
					Spare: 1, Keep: 2, MaxUses: 1 << 30,
					MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20,
				})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(pool.Close)
				executor.workers = pool
			}
			ctx := context.Background()
			// The first call reads and compiles what the ones after find.
			if err := w.call(ctx); err != nil {
				b.Fatal(err)
			}
			executor.metrics = observability.NewMetrics()
			executor.stages = observability.NewStages(executor.metrics, nil)
			b.ReportAllocs()
			for b.Loop() {
				if err := w.call(ctx); err != nil {
					b.Fatal(err)
				}
			}
			for stage, mean := range stageMeans(b, executor.metrics) {
				b.ReportMetric(mean, stage+"-ns/op")
			}
		})
	}
}

var stageSeries = regexp.MustCompile(`cs_invocation_stage_seconds_(sum|count)\{stage="([a-z]+)"\} ([0-9.e+-]+)`)

// stageMeans reads the mean time of each stage, in nanoseconds, from what
// metrics serve.
func stageMeans(tb testing.TB, metrics *observability.Metrics) map[string]float64 {
	tb.Helper()
	w := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	raw, err := io.ReadAll(w.Result().Body)
	if err != nil {
		tb.Fatal(err)
	}
	sums, counts := map[string]float64{}, map[string]float64{}
	for _, match := range stageSeries.FindAllStringSubmatch(string(raw), -1) {
		value, err := strconv.ParseFloat(match[3], 64)
		if err != nil {
			tb.Fatal(err)
		}
		if match[1] == "sum" {
			sums[match[2]] = value
		} else {
			counts[match[2]] = value
		}
	}
	means := map[string]float64{}
	for stage, count := range counts {
		if count > 0 {
			means[stage] = sums[stage] / count * 1e9
		}
	}
	return means
}
