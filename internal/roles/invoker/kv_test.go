package invoker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The keys of functions reach the storage as they were asked for, with
// their lifetime in seconds; a lifetime that is not positive is none.
func TestRuntimeKVPassesIncrementsAndConditionalSets(t *testing.T) {
	var asked []string
	store := &testutil.FakePersistence{
		KVIncrFn: func(_ context.Context, tenant, key string, delta int64, ttl time.Duration) (int64, error) {
			asked = append(asked, fmt.Sprintf("incr %s %s %d %v", tenant, key, delta, ttl))
			return 7, nil
		},
		KVSetIfFn: func(_ context.Context, tenant, key, value string, cond domain.KVCondition, ttl time.Duration) (bool, error) {
			asked = append(asked, fmt.Sprintf("setIf %s %s %s %v %v", tenant, key, value, cond.Absent, ttl))
			return true, nil
		},
	}
	kv := runtimeKV{store: store}
	ctx := context.Background()
	if n, err := kv.Incr(ctx, "acme", "c", 2, 60); err != nil || n != 7 {
		t.Fatalf("incr: %d, %v", n, err)
	}
	if _, err := kv.Incr(ctx, "acme", "c", 1, -5); err != nil {
		t.Fatal(err)
	}
	if wrote, err := kv.SetIf(ctx, "acme", "lock", `"me"`, domain.KVCondition{Absent: true}, 30); err != nil || !wrote {
		t.Fatalf("setIf: %v, %v", wrote, err)
	}
	want := []string{"incr acme c 2 1m0s", "incr acme c 1 0s", `setIf acme lock "me" true 30s`}
	if fmt.Sprint(asked) != fmt.Sprint(want) {
		t.Fatalf("the storage was asked %q, want %q", asked, want)
	}
}
