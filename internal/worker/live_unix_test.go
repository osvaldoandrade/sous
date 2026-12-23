//go:build unix

package worker

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"
)

// gatedKV holds a read of the key app:gate until open is closed.
type gatedKV struct {
	recordingKV
	open chan struct{}
}

func (k *gatedKV) Get(ctx context.Context, tenant, key string) (string, error) {
	if key == "app:gate" {
		select {
		case <-k.open:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return k.recordingKV.Get(ctx, tenant, key)
}

// lines collects what a job hands its Log.
type lines struct {
	mu   sync.Mutex
	seen []string
}

func (l *lines) log(line string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, line)
}

func (l *lines) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.seen)
}

// The invoker hands each line a function in a process logs to the Log of
// its job as it comes, while the function runs, and they are the lines of
// the outcome, in order.
func TestTheLinesOfAProcessReachTheJobAsTheyCome(t *testing.T) {
	kv := &gatedKV{open: make(chan struct{})}
	h := newHarness(t, func(c *Config) { c.KV = kv })
	raw := jsBundle(t, 64, `export default function() {
  cs.log.info("first");
  cs.kv.get("app:gate");
  cs.log.warn("second");
  return { statusCode: 200, body: "ok" };
}`)
	job := jobFor("acme", raw, 64, 10*time.Second)
	got := &lines{}
	job.Log = got.log
	done := make(chan []string, 1)
	go func() { done <- h.run(context.Background(), t, job).Logs }()
	deadline := time.Now().Add(5 * time.Second)
	for len(got.all()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if seen := got.all(); !slices.Equal(seen, []string{"[info] first"}) {
		t.Fatalf("while the function waits, the job was handed %q", seen)
	}
	close(kv.open)
	logs := <-done
	if seen := got.all(); !slices.Equal(seen, logs) || !slices.Equal(logs, []string{"[info] first", "[warn] second"}) {
		t.Fatalf("the job was handed %q; the outcome has %q", seen, logs)
	}
}

// Only the lines the invoker keeps within the log limit reach the job.
func TestTheJobIsHandedTheLinesWithinTheLimit(t *testing.T) {
	h := newHarness(t, func(c *Config) {
		c.Command = misbehaving(t, "flood")
		c.MaxLogBytes = 10_000
	})
	job := jobFor("acme", jsBundle(t, 64, `export default function() {}`), 64, 10*time.Second)
	got := &lines{}
	job.Log = got.log
	out := h.run(t.Context(), t, job)
	if seen := got.all(); !out.Truncated || len(seen) != 10 || !slices.Equal(seen, out.Logs) {
		t.Fatalf("the job was handed %d lines, the outcome has %d, truncated=%v", len(seen), len(out.Logs), out.Truncated)
	}
}
