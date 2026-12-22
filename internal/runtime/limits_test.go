package runtime

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A function that recurses without end fails with an error of its own. It
// does not grow the stack of the process until the process dies, taking every
// other function with it.
func TestEndlessRecursionIsAStackOverflow(t *testing.T) {
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	for name, source := range map[string]string{
		"plain":            `export default function(){ function f(n){ return f(n+1) + 1 } return f(0) }`,
		"through a native": `export default function(){ function f(n){ return [n].map(f)[0] } return f(0) }`,
		"caught and retried": `export default function(){
  function f(n){ try { return f(n+1) } catch (e) { return f(n+1) } }
  return f(0)
}`,
	} {
		t.Run(name, func(t *testing.T) {
			out := runner.Execute(t.Context(), spinningBundle(t, source), spinningRequest(20*time.Second))
			if out.Status != "error" || out.Error == nil || out.Error.Type != ErrorTypeStackOverflow || out.ResolvedCode != cserrors.CSRuntimeException {
				t.Fatalf("outcome = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
			}
			if !strings.Contains(out.Error.Message, "10000 calls") {
				t.Fatalf("message = %q", out.Error.Message)
			}
		})
	}
	// Recursion that ends is not the business of the limit.
	deep := `export default function(){ function f(n){ return n === 0 ? 0 : 1 + f(n-1) } return { statusCode: 200, body: String(f(5000)) } }`
	if out := runner.Execute(t.Context(), spinningBundle(t, deep), spinningRequest(20*time.Second)); out.Status != "success" || out.Result.Body != "5000" {
		t.Fatalf("5000 nested calls = %s %+v", out.Status, out.Error)
	}
}

type armedGuard struct{ limits []int64 }

func (g *armedGuard) Arm(limit int64) { g.limits = append(g.limits, limit) }

// The runtime arms the guard of its process with the limit of the version,
// which may differ from the manifest's, and before the function's code runs.
func TestTheRunnerArmsTheMemoryGuard(t *testing.T) {
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	raw := spinningBundle(t, `export default function(){ return { statusCode: 200, body: "ok" } }`) // memoryMb 64

	guard := &armedGuard{}
	ctx := WithMemoryGuard(t.Context(), guard)
	if out := runner.Execute(ctx, raw, spinningRequest(time.Second)); out.Status != "success" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	if len(guard.limits) != 1 || guard.limits[0] != 64<<20 {
		t.Fatalf("the guard was armed with %v; the manifest says 64 MB", guard.limits)
	}

	guard = &armedGuard{}
	ctx = WithLimits(WithMemoryGuard(t.Context(), guard), Limits{MemoryMB: 128})
	runner.Execute(ctx, raw, spinningRequest(time.Second))
	if len(guard.limits) != 1 || guard.limits[0] != 128<<20 {
		t.Fatalf("the guard was armed with %v; the version says 128 MB", guard.limits)
	}

	// A bundle that cannot be read runs no code: nothing to guard.
	guard = &armedGuard{}
	runner.Execute(WithMemoryGuard(t.Context(), guard), []byte("not a bundle"), spinningRequest(time.Second))
	if len(guard.limits) != 0 {
		t.Fatalf("the guard was armed for a bundle that did not load: %v", guard.limits)
	}
	// Without a guard, and without limits, nothing happens.
	ArmMemoryGuard(t.Context(), 1)
	if got := MemoryLimitMB(t.Context(), domain.Manifest{Limits: domain.ManifestLimits{MemoryMB: 32}}); got != 32 {
		t.Fatalf("MemoryLimitMB without limits = %d", got)
	}
}

// Each log line reaches the sink when it is written, in order, and no line
// beyond the log limit does.
func TestLogLinesReachTheSinkAsTheyAreWritten(t *testing.T) {
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 256*1024, 64*1024, 40)
	raw := spinningBundle(t, `export default function(){
  cs.log.info("one"); cs.log.warn("two"); cs.log.info("a line that does not fit in what is left of the log");
  cs.log.info("never kept");
  return { statusCode: 200, body: "ok" }
}`)
	var seen []string
	ctx := WithLogSink(t.Context(), func(line string) { seen = append(seen, line) })
	out := runner.Execute(ctx, raw, spinningRequest(time.Second))
	if out.Status != "success" || !out.Truncated {
		t.Fatalf("outcome = %s truncated=%v %+v", out.Status, out.Truncated, out.Error)
	}
	if len(seen) != len(out.Logs) || len(seen) != 3 || seen[0] != `[info] one` || seen[1] != `[warn] two` {
		t.Fatalf("the sink saw %q; the outcome has %q", seen, out.Logs)
	}
	size := 0
	for i := range seen {
		if seen[i] != out.Logs[i] {
			t.Fatalf("line %d: the sink saw %q, the outcome has %q", i, seen[i], out.Logs[i])
		}
		size += len(seen[i])
	}
	// The line that did not fit is cut where the limit is.
	if size != 40 {
		t.Fatalf("%d bytes of log with a limit of 40: %q", size, seen)
	}
	if LogSink(context.Background()) != nil {
		t.Fatal("a context without a sink has one")
	}
}

// A function that another runs inside the same process does not hand its
// lines to the sink of its caller: a nil sink takes away the one the context
// carries.
func TestANilSinkTakesAwayTheSinkOfTheCaller(t *testing.T) {
	caller := WithLogSink(t.Context(), func(string) {})
	if LogSink(WithLogSink(caller, nil)) != nil {
		t.Fatal("the callee hands its lines to the sink of its caller")
	}
	plain := t.Context()
	if WithLogSink(plain, nil) != plain {
		t.Fatal("a nil sink on a context without one made a new context")
	}
}

// A secret is taken out of a log line and an error before they are cut to
// their limits, so that the cut leaves no part of it behind.
func TestSecretsAreTakenOutBeforeTheCut(t *testing.T) {
	const secret = "s3cr3t-value-0123456789"
	ctx := WithEnv(t.Context(), map[string]string{"TOKEN": secret})

	// The limit falls in the middle of where the secret was.
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 256*1024, 30, 30)
	raw := spinningBundle(t, `export default function() {
  cs.log.info("key " + cs.env.get("TOKEN") + " and more");
  throw new Error("refused " + cs.env.get("TOKEN"))
}`)
	out := runner.Execute(ctx, raw, spinningRequest(5*time.Second))
	if out.Status != "error" || out.Error == nil || len(out.Logs) != 1 {
		t.Fatalf("outcome = %s %+v, logs %q", out.Status, out.Error, out.Logs)
	}
	for _, text := range []string{out.Logs[0], out.Error.Message} {
		if strings.Contains(text, secret[:4]) {
			t.Fatalf("part of the secret is left in %q", text)
		}
	}
	if !strings.HasPrefix(out.Logs[0], `[info] key [redacted]`) || !strings.Contains(out.Error.Message, "[redacted]") {
		t.Fatalf("log %q, error %q", out.Logs[0], out.Error.Message)
	}
}

func TestRedact(t *testing.T) {
	secrets := map[string]string{"A": "abcdef", "B": "xxabc", "C": "ab", "D": `quo"te`}
	for in, want := range map[string]string{
		"":                "",
		"nothing":         "nothing",
		"abcdef":          "[redacted]",
		"--xxabcdef--":    "--[redacted]--",
		"abcdef abcdef":   "[redacted] [redacted]",
		"ab is too short": "ab is too short",
		`{"v":"quo\"te"}`: `{"v":"[redacted]"}`,
		`quo"te`:          "[redacted]",
		"abcdabcdef":      "abcd[redacted]",
	} {
		if got := Redact(in, secrets); got != want {
			t.Errorf("Redact(%q) = %q, want %q", in, got, want)
		}
	}
	if got := Redact("abcdef", nil); got != "abcdef" {
		t.Fatalf("without secrets = %q", got)
	}
}
