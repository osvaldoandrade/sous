//go:build unix

package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// benchSource is a cs-js function whose helpers take at least size bytes,
// as those of a bundled library do, and whose handler calls three of them.
func benchSource(size int) string {
	var b strings.Builder
	for i := 0; b.Len() < size; i++ {
		fmt.Fprintf(&b, `function helper_%[1]d(input) {
  const table = ["alpha-%[1]d", "beta-%[1]d", "gamma-%[1]d", "delta-%[1]d"];
  let acc = %[1]d;
  for (let i = 0; i < input.length; i++) { acc = (acc * 31 + input.charCodeAt(i)) %% 1000003; }
  return { id: %[1]d, acc: acc, label: table[acc %% table.length], nested: { a: %[1]d * 2, b: "value-%[1]d", c: [%[1]d, %[1]d + 1, %[1]d + 2] } };
}
`, i)
	}
	b.WriteString(`export default function handle(event, ctx) {
  const out = [helper_0("bench"), helper_1("bench"), helper_2("bench")];
  return { statusCode: 200, headers: {}, body: JSON.stringify(out) };
}
`)
	return b.String()
}

// BenchmarkPoolExecute measures an invocation of a cs-js function, a small
// one and one of about 220 KB, through a Pool: in a process kept from the
// last invocation of the function, in a spare process that was ready, and
// in a process started for it.
func BenchmarkPoolExecute(b *testing.B) {
	starts := []struct {
		how      string
		function string
		spare    int
		keep     int
	}{
		{StartKept, "acme/bench@1", 1, 1},
		{StartSpare, "", 1, 0},
		{StartOnDemand, "", 0, 0},
	}
	sizes := []struct {
		name  string
		bytes int
	}{{"small", 1 << 10}, {"large", 220 << 10}}
	for _, start := range starts {
		for _, size := range sizes {
			b.Run(start.how+"/"+size.name, func(b *testing.B) {
				benchmarkPool(b, start.how, start.function, start.spare, start.keep, size.bytes)
			})
		}
	}
}

func benchmarkPool(b *testing.B, how, function string, spare, keep, size int) {
	var last atomic.Value
	pool, err := New(Config{
		// A kept process runs every invocation of the benchmark.
		Spare: spare, Keep: keep, MaxUses: 1 << 30,
		MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20,
		Started: func(how string) { last.Store(how) },
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(pool.Close)
	manifest, err := json.Marshal(manifestFor(domain.RuntimeCSJS, 128))
	if err != nil {
		b.Fatal(err)
	}
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(benchSource(size)), "manifest.json": manifest})
	if err != nil {
		b.Fatal(err)
	}
	deadline := time.Now().Add(time.Hour)
	job := Job{
		Function: function,
		Bundle:   raw,
		Request: domain.InvocationRequest{
			ActivationID: "act-bench", RequestID: "req-bench", Tenant: "acme", Namespace: "default",
			Ref:        domain.Ref{Function: "bench", Version: 1},
			Trigger:    domain.Trigger{Type: "http", Source: map[string]any{}},
			Event:      map[string]any{},
			DeadlineMS: deadline.UnixMilli(),
		},
		MemoryMB: 128,
		Deadline: deadline,
	}
	run := func() {
		out, err := pool.Execute(context.Background(), job)
		if err != nil {
			b.Fatal(err)
		}
		if out.Status != "success" {
			b.Fatalf("status %s: %+v", out.Status, out.Error)
		}
	}
	// A kept process is there from the run before; a spare one is waited
	// for outside the measure.
	if how == StartKept {
		run()
	}
	b.ReportAllocs()
	for b.Loop() {
		if how == StartSpare {
			b.StopTimer()
			awaitSpares(b, pool)
			b.StartTimer()
		}
		run()
		if got := last.Load(); got != how {
			b.Fatalf("the invocation started as %v, not %s", got, how)
		}
	}
}

// awaitSpares waits until every spare process of the pool is ready.
func awaitSpares(b *testing.B, pool *Pool) {
	b.Helper()
	for stop := time.Now().Add(10 * time.Second); len(pool.spares) < cap(pool.spares); {
		if time.Now().After(stop) {
			b.Fatal("the spare processes did not come up")
		}
		time.Sleep(time.Millisecond)
	}
}
