package runtime

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

func TestMemoryKVIncrAndSetIf(t *testing.T) {
	ctx := context.Background()
	kv := NewMemoryKV()
	if n, err := kv.Incr(ctx, "t1", "c", 2, 0); err != nil || n != 2 {
		t.Fatalf("a new counter: %d, %v", n, err)
	}
	if n, err := kv.Incr(ctx, "t1", "c", -5, 0); err != nil || n != -3 {
		t.Fatalf("down: %d, %v", n, err)
	}
	if v, _ := kv.Get(ctx, "t1", "c"); v != "-3" {
		t.Fatalf("stored %q", v)
	}
	if n, _ := kv.Incr(ctx, "t2", "c", 1, 0); n != 1 {
		t.Fatalf("another tenant shares the counter: %d", n)
	}
	_ = kv.Set(ctx, "t1", "s", `"text"`, 0)
	if _, err := kv.Incr(ctx, "t1", "s", 1, 0); !errors.Is(err, domain.ErrKVNotInteger) {
		t.Fatalf("a string: %v", err)
	}

	equals := func(s string) domain.KVCondition { return domain.KVCondition{Equals: &s} }
	steps := []struct {
		name  string
		value string
		cond  domain.KVCondition
		want  bool
	}{
		{"absent, on no value", `"a"`, domain.KVCondition{Absent: true}, true},
		{"absent, on a value", `"b"`, domain.KVCondition{Absent: true}, false},
		{"equals the value", `{"v":1}`, equals(`"a"`), true},
		{"equals, as JSON", `{"v":2}`, equals(`{ "v": 1.0 }`), true},
		{"equals another value", `{"v":3}`, equals(`{"v":1}`), false},
	}
	for _, s := range steps {
		if wrote, err := kv.SetIf(ctx, "t1", "lock", s.value, s.cond, 0); err != nil || wrote != s.want {
			t.Fatalf("%s: wrote %v, %v", s.name, wrote, err)
		}
	}
	if v, _ := kv.Get(ctx, "t1", "lock"); v != `{"v":2}` {
		t.Fatalf("the lock holds %q", v)
	}
	if _, err := kv.SetIf(ctx, "t1", "lock", "1", domain.KVCondition{}, 0); !errors.Is(err, domain.ErrKVCondition) {
		t.Fatalf("no condition: %v", err)
	}
}

// A counter created with a lifetime keeps it while it counts, and starts
// again once it expired; a lock expires and can be taken again.
func TestMemoryKVLifetimes(t *testing.T) {
	ctx := context.Background()
	kv := NewMemoryKV()
	kv.data[memoryKey{"t", "c"}] = memoryItem{value: "5", expiresAt: time.Now().Add(-time.Second)}
	if n, err := kv.Incr(ctx, "t", "c", 1, 60); err != nil || n != 1 {
		t.Fatalf("an expired counter starts again: %d, %v", n, err)
	}
	created := kv.data[memoryKey{"t", "c"}].expiresAt
	if created.IsZero() || time.Until(created) > time.Minute {
		t.Fatalf("a new counter expires at %v", created)
	}
	if _, err := kv.Incr(ctx, "t", "c", 1, 3600); err != nil {
		t.Fatal(err)
	}
	if kept := kv.data[memoryKey{"t", "c"}].expiresAt; !kept.Equal(created) {
		t.Fatalf("a counter that has a value took a new expiry: %v, was %v", kept, created)
	}
	kv.data[memoryKey{"t", "lock"}] = memoryItem{value: `"x"`, expiresAt: time.Now().Add(-time.Second)}
	if wrote, err := kv.SetIf(ctx, "t", "lock", `"y"`, domain.KVCondition{Absent: true}, 30); err != nil || !wrote {
		t.Fatalf("an expired lock is taken again: %v, %v", wrote, err)
	}
}

// Increments at once all count, and of conditional writes at once only one
// takes a key that has no value.
func TestMemoryKVIsAtomic(t *testing.T) {
	const workers, each = 16, 200
	kv := NewMemoryKV()
	var wg sync.WaitGroup
	taken := make(chan bool, workers)
	for range workers {
		wg.Go(func() {
			for range each {
				if _, err := kv.Incr(context.Background(), "t", "c", 1, 0); err != nil {
					t.Error(err)
					return
				}
			}
			wrote, err := kv.SetIf(context.Background(), "t", "lock", `"me"`, domain.KVCondition{Absent: true}, 0)
			if err != nil {
				t.Error(err)
			}
			taken <- wrote
		})
	}
	wg.Wait()
	close(taken)
	if v, _ := kv.Get(context.Background(), "t", "c"); v != "3200" {
		t.Fatalf("%d increments of %d workers make %s", each, workers, v)
	}
	winners := 0
	for wrote := range taken {
		if wrote {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("%d workers took the lock", winners)
	}
}

// cs.kv.incr and cs.kv.setIf do as the contract says, each with an op of
// its own in the manifest.
func TestCsJSIncrementsAndSetsIf(t *testing.T) {
	manifest := baseManifest()
	manifest.Capabilities.KV.Ops = domain.KVOps
	kv := NewMemoryKV()
	r := NewRunner(kv, NopCodeQ{}, 0, 0, 0)
	script := `export default function () {
  const counts = [cs.kv.incr("ctr:n"), cs.kv.incr("ctr:n", 41), cs.kv.incr("ctr:n", -2, { ttlSeconds: 60 })]
  const sets = [
    cs.kv.setIf("ctr:lock", { owner: "a" }, { ifAbsent: true, ttlSeconds: 30 }),
    cs.kv.setIf("ctr:lock", { owner: "b" }, { ifAbsent: true }),
    cs.kv.setIf("ctr:lock", { owner: "c" }, { equals: { owner: "b" } }),
    cs.kv.setIf("ctr:lock", { owner: "d" }, { equals: { owner: "a" } }),
  ]
  return { counts, sets, lock: cs.kv.get("ctr:lock") }
}`
	out := r.Execute(t.Context(), buildBundle(t, manifest, script), invocationReq("api", nil, time.Now().Add(time.Second)))
	want := `{"counts":[1,42,40],"lock":{"owner":"d"},"sets":[true,false,false,true]}`
	if out.Status != "success" || out.Result.Body != want {
		t.Fatalf("got %s %+v %+v, want %s", out.Status, out.Result, out.Error, want)
	}
	if v, _ := kv.Get(t.Context(), "t_abc123", "ctr:n"); v != "40" {
		t.Fatalf("the counter holds %q", v)
	}
}

func TestCsJSRefusesWhatIncrAndSetIfCannotTake(t *testing.T) {
	for _, tc := range []struct {
		name, ops, call string
		code            cserrors.Code
	}{
		{"incr without its op", `["get", "set"]`, `cs.kv.incr("ctr:n")`, cserrors.CSRuntimeCapDenied},
		{"setIf without its op", `["get", "set"]`, `cs.kv.setIf("ctr:n", 1, { ifAbsent: true })`, cserrors.CSRuntimeCapDenied},
		{"incr by a fraction", `["incr"]`, `cs.kv.incr("ctr:n", 1.5)`, cserrors.CSValidationFailed},
		{"incr by text", `["incr"]`, `cs.kv.incr("ctr:n", "2")`, cserrors.CSValidationFailed},
		{"incr past the range", `["incr"]`, `cs.kv.incr("ctr:n", 2 ** 53)`, cserrors.CSValidationFailed},
		{"incr by infinity", `["incr"]`, `cs.kv.incr("ctr:n", Infinity)`, cserrors.CSValidationFailed},
		{"incr of text", `["set", "incr"]`, `cs.kv.set("ctr:n", "one"); cs.kv.incr("ctr:n")`, cserrors.CSValidationFailed},
		{"setIf without a condition", `["setIf"]`, `cs.kv.setIf("ctr:n", 1, {})`, cserrors.CSValidationFailed},
		{"setIf with both", `["setIf"]`, `cs.kv.setIf("ctr:n", 1, { ifAbsent: true, equals: 1 })`, cserrors.CSValidationFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := baseManifest()
			var ops []string
			for _, op := range domain.KVOps {
				if strings.Contains(tc.ops, `"`+op+`"`) {
					ops = append(ops, op)
				}
			}
			manifest.Capabilities.KV.Ops = ops
			script := `export default function () { ` + tc.call + `; return { statusCode: 200 } }`
			out := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0).Execute(t.Context(), buildBundle(t, manifest, script), invocationReq("api", nil, time.Now().Add(time.Second)))
			if out.Status != "error" || out.Error == nil || !strings.Contains(out.Error.Message, string(tc.code)) {
				t.Fatalf("got %s %+v, want %s", out.Status, out.Error, tc.code)
			}
		})
	}
}
