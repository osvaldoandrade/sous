package invoker

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/worker"
)

// BenchmarkLogWriting measures a warm synchronous call of a function that
// logs three lines, with a store that answers at once, inside the invoker and
// in a process kept for the function: with its log written at the end, the
// default, and live. The default must cost what it cost before logs could be
// live.
func BenchmarkLogWriting(b *testing.B) {
	const source = `export default function(){ cs.log.info("one"); cs.log.info("two"); cs.log.warn("three"); return { statusCode: 200, body: "ok" } }`
	for _, logs := range []string{domain.LogsEnd, domain.LogsLive} {
		for _, apart := range []bool{false, true} {
			name := "logs=" + logs + "/in-invoker"
			if apart {
				name = "logs=" + logs + "/kept-process"
			}
			b.Run(name, func(b *testing.B) {
				w := newWarmCallOf(b, 0, source, domain.VersionConfig{Logs: logs})
				if apart {
					pool, err := worker.New(worker.Config{
						Spare: 1, Keep: 2, MaxUses: 1 << 30,
						MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20,
					})
					if err != nil {
						b.Fatal(err)
					}
					b.Cleanup(pool.Close)
					w.executor.workers = pool
				}
				ctx := context.Background()
				if err := w.call(ctx); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					if err := w.call(ctx); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
