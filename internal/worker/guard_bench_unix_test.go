//go:build unix

package worker

import (
	"encoding/json"
	"io"
	"os"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// BenchmarkKeptProcessCall measures what a process kept for a function does
// for each invocation, in this process so that a profile sees it: the loop
// of runChild from the invocation it took to the outcome it sent. Reading
// the invocation from the pipe is left out.
func BenchmarkKeptProcessCall(b *testing.B) {
	for _, size := range []struct {
		name  string
		bytes int
	}{{"small", 1 << 10}, {"large", 220 << 10}} {
		b.Run(size.name, func(b *testing.B) {
			c := keptChild(b)
			run, raw := keptInvocation(b, size.bytes, 128)
			call := func() {
				if err := c.serve(c.take(run, raw)); err != nil {
					b.Fatal(err)
				}
			}
			// The process ran the function before.
			call()
			b.ReportAllocs()
			for b.Loop() {
				call()
			}
		})
	}
}

// keptChild returns the side of a function's process that runs it, in this
// process, with what it sends going nowhere.
func keptChild(tb testing.TB) *child {
	tb.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		tb.Fatal(err)
	}
	go func() { _, _ = io.Copy(io.Discard, r) }()
	tb.Cleanup(func() {
		_ = w.Close()
		_ = r.Close()
	})
	return &child{w: w, pending: map[uint64]chan replyMessage{}}
}

// keptInvocation returns an invocation of a cs-js function of about size
// bytes that may use memoryMB, and its bundle.
func keptInvocation(tb testing.TB, size, memoryMB int) (runMessage, []byte) {
	tb.Helper()
	manifest, err := json.Marshal(manifestFor(domain.RuntimeCSJS, memoryMB))
	if err != nil {
		tb.Fatal(err)
	}
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(benchSource(size)), "manifest.json": manifest})
	if err != nil {
		tb.Fatal(err)
	}
	return runMessage{
		Request: domain.InvocationRequest{
			ActivationID: "act-bench", RequestID: "req-bench", Tenant: "acme", Namespace: "default",
			Ref:        domain.Ref{Function: "bench", Version: 1},
			Trigger:    domain.Trigger{Type: "http", Source: map[string]any{}},
			Event:      map[string]any{},
			DeadlineMS: time.Now().Add(time.Hour).UnixMilli(),
		},
		MemoryMB:       memoryMB,
		MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20,
	}, raw
}
