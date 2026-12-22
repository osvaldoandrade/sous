package invocation

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// BenchmarkAdmitAndEnter measures what an invocation whose caller waits does
// at the gate, from many goroutines at once (run it with -cpu 1,4,8): it takes
// a place in the invoker, in its tenant's share and in its version's line,
// and gives them back.
func BenchmarkAdmitAndEnter(b *testing.B) {
	for _, tenants := range []int{1, 1000} {
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			gate := NewGate(1<<20, NewTenantShares(1<<20))
			deadline := time.Now().Add(time.Hour).UnixMilli()
			reqs := make([]domain.InvocationRequest, tenants)
			for i := range reqs {
				reqs[i] = domain.InvocationRequest{
					Tenant: fmt.Sprintf("tenant-%d", i), Namespace: "default", Ref: domain.Ref{Function: "fn", Version: 1},
					Trigger: domain.Trigger{Type: "http"}, DeadlineMS: deadline,
				}
			}
			ctx := context.Background()
			var goroutines atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := goroutines.Add(1) * 7919
				for pb.Next() {
					req := reqs[i%uint64(len(reqs))]
					i++
					release, err := gate.Admit(ctx, req)
					if err != nil {
						b.Error(err)
						return
					}
					leave, err := gate.EnterVersion(ctx, req, 1<<20)
					if err != nil {
						b.Error(err)
						return
					}
					leave()
					release()
				}
			})
		})
	}
}
