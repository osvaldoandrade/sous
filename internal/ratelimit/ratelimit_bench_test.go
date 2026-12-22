package ratelimit

import (
	"fmt"
	"sync/atomic"
	"testing"
)

// BenchmarkAllow measures Allow from many goroutines at once (run it with
// -cpu 1,4,8): for one tenant, for many tenants that all have a bucket, and
// for a tenant whose every request is refused.
func BenchmarkAllow(b *testing.B) {
	for _, bench := range []struct {
		name    string
		tenants int
		rps     float64
		burst   int
	}{
		// A rate that refuses nothing measures what the limiter does
		// around the bucket.
		{"tenants=1", 1, 1e9, 1e9},
		{"tenants=1000", 1000, 1e9, 1e9},
		{"tenants=10000", 10000, 1e9, 1e9},
		{"refused", 1, 1e-9, 1},
	} {
		b.Run(bench.name, func(b *testing.B) {
			names := make([]string, bench.tenants)
			for i := range names {
				names[i] = fmt.Sprintf("tenant-%d", i)
			}
			l := New(bench.rps, bench.burst)
			for _, name := range names {
				l.Allow(name)
			}
			var goroutines atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				// Each goroutine walks the tenants from a place of its own.
				i := goroutines.Add(1) * 7919
				for pb.Next() {
					l.Allow(names[i%uint64(len(names))])
					i++
				}
			})
		})
	}
}
