package deferred

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// durableWrite is how long a durable write of CefasDB takes, at its p50 on
// the reference machine (test/stack/results/sync.json), whatever it writes.
const durableWrite = 7 * time.Millisecond

// slowStore takes durableWrite for every write, of one record or of many.
type slowStore struct{ written atomic.Int64 }

func (s *slowStore) RecordActivations(_ context.Context, recs []domain.FinishedActivation) error {
	time.Sleep(durableWrite)
	s.written.Add(int64(len(recs)))
	return nil
}

func (s *slowStore) RecordActivation(context.Context, domain.Activation, []string, time.Duration) error {
	time.Sleep(durableWrite)
	s.written.Add(1)
	return nil
}

func (s *slowStore) StartActivation(context.Context, domain.Activation, time.Duration) (bool, error) {
	return true, nil
}

func (s *slowStore) CompleteActivation(context.Context, domain.Activation, time.Duration) (bool, error) {
	return true, nil
}

func (s *slowStore) SaveActivationLogs(context.Context, domain.Activation, []string, time.Duration) error {
	return nil
}

// BenchmarkRecorder records b.N activations of calls whose caller waits,
// from one caller at a time and from 64 at once, with the durable recorder
// (each caller waits for its write) and with the deferred one (the callers
// go on, and the writer writes what waited, many records a write). It
// reports how long Finish kept a caller (p50 and p95), and how many records
// were durable per second, the time to write what the deferred recorder
// held when it closed included.
//
//	go test -run '^$' -bench BenchmarkRecorder -benchmem -count=10 ./internal/app/invocation/deferred/
func BenchmarkRecorder(b *testing.B) {
	for _, callers := range []int{1, 64} {
		for _, kind := range []string{"durable", "deferred"} {
			b.Run(fmt.Sprintf("%s/callers=%d", kind, callers), func(b *testing.B) {
				s := &slowStore{}
				var r invocation.Recorder = invocation.NewDurableRecorder(s)
				drain := func() {}
				if kind == "deferred" {
					d := New(s, Options{})
					r, drain = d, func() { _ = d.Close(context.Background()) }
				}
				rec := invocation.Record{
					Activation: domain.Activation{ActivationID: "a", Tenant: "acme", Function: "pay", Status: "success"},
					Logs:       []string{"a line"}, TTL: time.Hour, Deferred: true,
				}
				took := make([][]time.Duration, callers)
				var wg sync.WaitGroup
				b.ReportAllocs()
				b.ResetTimer()
				started := time.Now()
				for c := range callers {
					n := b.N / callers
					if c < b.N%callers {
						n++
					}
					took[c] = make([]time.Duration, 0, n)
					wg.Add(1)
					go func() {
						defer wg.Done()
						for range n {
							at := time.Now()
							if err := r.Finish(context.Background(), rec); err != nil {
								b.Error(err)
								return
							}
							took[c] = append(took[c], time.Since(at))
						}
					}()
				}
				wg.Wait()
				drain()
				elapsed := time.Since(started)
				b.StopTimer()
				if got := s.written.Load(); got != int64(b.N) {
					b.Fatalf("%d of %d records written", got, b.N)
				}
				all := slices.Concat(took...)
				slices.Sort(all)
				micros := func(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1e3 }
				b.ReportMetric(micros(all[len(all)/2]), "p50-µs")
				b.ReportMetric(micros(all[len(all)*95/100]), "p95-µs")
				b.ReportMetric(float64(b.N)/elapsed.Seconds(), "records/s")
			})
		}
	}
}
