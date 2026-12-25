//go:build unix

package worker

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// handOverCase is an invocation and its outcome, as the two sides of a
// hand-over encode and decode them.
type handOverCase struct {
	name   string
	job    Job
	output runtime.ExecutionOutput
}

// handOverCases are the invocation of the benchmarks of the pool, which
// carries the least an invocation can, and one of a function with secrets, a
// policy for its requests, an event and a response of about a kilobyte, and
// a trace.
func handOverCases() []handOverCase {
	deadline := time.Now().Add(time.Hour)
	request := domain.InvocationRequest{
		ActivationID: "act-bench", RequestID: "req-bench", Tenant: "acme", Namespace: "default",
		Ref:        domain.Ref{Function: "bench", Version: 1},
		Trigger:    domain.Trigger{Type: "http", Source: map[string]any{}},
		Event:      map[string]any{},
		DeadlineMS: deadline.UnixMilli(),
	}
	timing := runtime.Timing{Started: time.Now(), Ran: 90 * time.Microsecond, Compile: time.Microsecond, CodeHits: 1}
	plain := handOverCase{
		name: "plain",
		job:  Job{Function: "acme/bench@1", Request: request, MemoryMB: 128, Deadline: deadline},
		output: runtime.ExecutionOutput{
			Status: "success", Runtime: domain.RuntimeCSJS, Timing: timing,
			Result: &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{}, Body: "ok"},
		},
	}

	loaded := plain
	loaded.name = "loaded"
	loaded.job.Env = map[string]string{}
	for i := range 5 {
		loaded.job.Env[fmt.Sprintf("SECRET_%d", i)] = strings.Repeat("s", 40)
	}
	policy := egress.Policy{DefaultDeny: true}
	for i := range 10 {
		policy.AllowedHosts = append(policy.AllowedHosts, fmt.Sprintf("api-%d.example.com", i))
	}
	loaded.job.Egress = &policy
	loaded.job.Trace = map[string]string{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}
	loaded.job.Request.Principal = domain.Principal{Sub: "user:1", Roles: []string{"role:app", "role:worker"}}
	loaded.job.Request.Trigger.Source = map[string]any{"method": "POST", "path": "/orders", "headers": map[string]any{"content-type": "application/json"}}
	loaded.job.Request.Event = map[string]any{"order": strings.Repeat("e", 1000), "items": []any{1.0, 2.0, 3.0}}
	loaded.output.Result = &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{"content-type": "application/json"}, Body: strings.Repeat("r", 1000)}
	loaded.output.Logs = []string{"[info] started", "[info] done"}
	return []handOverCase{plain, loaded}
}

// BenchmarkHandOverMessages measures what the two sides of a hand-over spend
// on its messages, without the pipes between them and without the function:
// the invoker encodes the invocation into its frame, the process reads and
// decodes it, encodes the outcome into its frame, and the invoker reads and
// decodes that. The steps are measured apart and together.
func BenchmarkHandOverMessages(b *testing.B) {
	pool := &Pool{cfg: Config{MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20}}
	// The process holds the bundle: the invocation comes without it.
	w := &process{hasBundle: true}
	for _, tc := range handOverCases() {
		encodeRun := func(b *testing.B, to *bytes.Buffer) {
			run := pool.runMessage(tc.job)
			header, err := handOverHeader(w, tc.job, &run)
			if err != nil {
				b.Fatal(err)
			}
			if err := writeFrame(to, frameRun, header); err != nil {
				b.Fatal(err)
			}
		}
		decodeRun := func(b *testing.B, from *bufio.Reader) {
			kind, payload, err := readFrame(from, maxFrameBytes)
			if err != nil || kind != frameRun {
				b.Fatalf("frame %q: %v", kind, err)
			}
			var run runMessage
			if err := json.Unmarshal(payload, &run); err != nil {
				b.Fatal(err)
			}
		}
		encodeDone := func(b *testing.B, to *bytes.Buffer) {
			if err := writeJSON(to, frameDone, doneMessage{Output: tc.output}); err != nil {
				b.Fatal(err)
			}
		}
		decodeDone := func(b *testing.B, from *bufio.Reader) {
			kind, payload, err := readFrame(from, maxAnswerBytes)
			if err != nil || kind != frameDone {
				b.Fatalf("frame %q: %v", kind, err)
			}
			if _, err := readDone(payload); err != nil {
				b.Fatal(err)
			}
		}
		var runFrame, doneFrame, out bytes.Buffer
		encodeRun(b, &runFrame)
		encodeDone(b, &doneFrame)
		reader := bytes.NewReader(nil)
		buffered := bufio.NewReaderSize(reader, 64<<10)
		from := func(frame []byte) *bufio.Reader {
			reader.Reset(frame)
			buffered.Reset(reader)
			return buffered
		}
		steps := []struct {
			name string
			step func(b *testing.B)
		}{
			{"encode_run", func(b *testing.B) { out.Reset(); encodeRun(b, &out) }},
			{"decode_run", func(b *testing.B) { decodeRun(b, from(runFrame.Bytes())) }},
			{"encode_done", func(b *testing.B) { out.Reset(); encodeDone(b, &out) }},
			{"decode_done", func(b *testing.B) { decodeDone(b, from(doneFrame.Bytes())) }},
			{"round_trip", func(b *testing.B) {
				out.Reset()
				encodeRun(b, &out)
				decodeRun(b, from(out.Bytes()))
				out.Reset()
				encodeDone(b, &out)
				decodeDone(b, from(out.Bytes()))
			}},
		}
		for _, s := range steps {
			b.Run(tc.name+"/"+s.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					s.step(b)
				}
				b.ReportMetric(float64(runFrame.Len()+doneFrame.Len()), "frame-bytes")
			})
		}
	}
}
