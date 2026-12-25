package python

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// BenchmarkAHostCallOverTheBridge measures what a host call of a cs-python
// function costs, from the call in Python to its answer back in Python: the
// function makes the calls in a loop and times them itself, so that the
// start of its interpreter is left out. It reports ns/call; ns/op is a whole
// invocation of 2000 calls.
func BenchmarkAHostCallOverTheBridge(b *testing.B) {
	if _, err := exec.LookPath("python3"); err != nil {
		b.Skip(err)
	}
	const calls = 2000
	for _, bench := range []struct{ name, call string }{
		{"kv.get", `cs.kv.get("ctr:key")`},
		{"kv.set", `cs.kv.set("ctr:key", {"n": i})`},
		{"env.get", `cs.env.get("TOKEN")`},
		{"log", `cs.log.info("line", i)`},
		{"print", `print("line", i)`},
	} {
		b.Run(bench.name, func(b *testing.B) {
			src := `
import cs, time
def handler(event, ctx):
    n = event["n"]
    started = time.perf_counter_ns()
    for i in range(n):
        ` + bench.call + `
    return (time.perf_counter_ns() - started) / n
`
			d := &doubles{kv: rt.NewMemoryKV(), codeq: &recordingCodeQ{}, cadence: &heartbeats{}}
			r := bridgeRunner(d, 64<<20)
			bundle := probeBundle(src)
			ctx := rt.WithEnv(b.Context(), map[string]string{"TOKEN": "value"})
			var total float64
			runs := 0
			for b.Loop() {
				req := defaultInvocation(30 * time.Second)
				req.Event = map[string]any{"n": calls}
				out := r.Execute(ctx, bundle, req)
				if out.Status != "success" {
					b.Fatalf("%s %+v", out.Status, out.Error)
				}
				var perCall float64
				if err := json.Unmarshal([]byte(out.Result.Body), &perCall); err != nil {
					b.Fatal(err)
				}
				total += perCall
				runs++
			}
			b.ReportMetric(total/float64(runs), "ns/call")
		})
	}
}

// BenchmarkAnInvocation measures a whole invocation of a cs-python function
// that answers at once: the interpreter's start, the load of function.py, the
// request and the answer over the bridge.
func BenchmarkAnInvocation(b *testing.B) {
	if _, err := exec.LookPath("python3"); err != nil {
		b.Skip(err)
	}
	r := bridgeRunner(&doubles{kv: rt.NewMemoryKV(), codeq: &recordingCodeQ{}, cadence: &heartbeats{}}, 0)
	bundle := probeBundle("def handler(event, ctx):\n    return {\"statusCode\": 200, \"body\": \"ok\"}\n")
	for b.Loop() {
		out := r.Execute(b.Context(), bundle, defaultInvocation(10*time.Second))
		if out.Status != "success" {
			b.Fatalf("%s %+v", out.Status, out.Error)
		}
	}
}

// BenchmarkAnInvocationOfAKeptInterpreter measures what BenchmarkAnInvocation
// does with a runner that keeps the interpreter, as that of a function's
// process does: after the first, every invocation is a request and an answer
// over the bridge of the interpreter kept from the last one.
func BenchmarkAnInvocationOfAKeptInterpreter(b *testing.B) {
	if _, err := exec.LookPath("python3"); err != nil {
		b.Skip(err)
	}
	r := New(rt.Wiring{IsolatePython: isolation() == nil, KeepPython: true})
	b.Cleanup(r.Close)
	bundle := probeBundle("def handler(event, ctx):\n    return {\"statusCode\": 200, \"body\": \"ok\"}\n")
	if out := r.Execute(b.Context(), bundle, defaultInvocation(time.Hour)); out.Status != "success" {
		b.Fatalf("%s %+v", out.Status, out.Error)
	}
	for b.Loop() {
		out := r.Execute(b.Context(), bundle, defaultInvocation(time.Hour))
		if out.Status != "success" {
			b.Fatalf("%s %+v", out.Status, out.Error)
		}
	}
}

// discard is an io.WriteCloser that keeps nothing.
type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
func (discard) Close() error                { return nil }

// BenchmarkTheRunnersSideOfAHostCall measures what the runner spends on a
// host call: decoding the frame, the call itself on a host over keys in
// memory, and encoding and writing its answer. The rest of a call over the
// bridge is the interpreter's side and the pipes between them.
func BenchmarkTheRunnersSideOfAHostCall(b *testing.B) {
	h := (&doubles{kv: rt.NewMemoryKV(), codeq: &recordingCodeQ{}, cadence: &heartbeats{}}).host(defaultInvocation(time.Minute), nil)
	s, err := newSession(b.Context(), h, nil, discard{}, []byte(`{}`), 1, false)
	if err != nil {
		b.Fatal(err)
	}
	raw := []byte(`{"type":"call","id":7,"op":"kv.get","args":{"key":"ctr:key"}}`)
	for b.Loop() {
		m, err := decodeMessage(raw)
		if err != nil {
			b.Fatal(err)
		}
		if err := s.handle(m); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkTheMeasureOfAScratchDirectory measures what a runner that keeps an
// interpreter which runs as the user of the server spends after each answer
// to know that its scratch directory is within its quota: for a bundle of
// function.py and its manifest, and for one with 3000 files in 300
// directories besides.
func BenchmarkTheMeasureOfAScratchDirectory(b *testing.B) {
	for name, vendored := range map[string]int{"a small bundle": 0, "a bundle of 3000 files": 3000} {
		b.Run(name, func(b *testing.B) {
			files := map[string][]byte{"manifest.json": []byte("{}"), entryFile: []byte("pass\n")}
			for i := range vendored {
				files[fmt.Sprintf("vendor/p%d/m%d.py", i%300, i)] = []byte("VALUE = 1\n")
			}
			p, err := newSharedPlace(defaultScratch)
			if err != nil {
				b.Fatal(err)
			}
			defer p.remove()
			if err := writeScratch(p.scratch(), files); err != nil {
				b.Fatal(err)
			}
			p.begin()
			for b.Loop() {
				if !p.withinQuota() {
					b.Fatal("a scratch directory nothing was written to is not within its quota")
				}
			}
		})
	}
}
