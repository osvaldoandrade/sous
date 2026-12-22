package runtime

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

func spinningBundle(t *testing.T, source string) []byte {
	t.Helper()
	manifest, _ := json.Marshal(domain.Manifest{
		Schema: "cs.function.script.v1", Runtime: "cs-js", Entry: "function.js", Handler: "default",
		Limits: domain.ManifestLimits{TimeoutMS: 30000, MemoryMB: 64, MaxConcurrency: 1},
		Capabilities: domain.ManifestCapabilities{
			KV:    domain.ManifestKVCaps{Prefixes: []string{"x:"}, Ops: []string{"get"}},
			CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{"x.*"}},
			HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{"example.com"}, TimeoutMS: 1000},
		},
	})
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(source), "manifest.json": manifest})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func spinningRequest(deadline time.Duration) domain.InvocationRequest {
	return domain.InvocationRequest{
		ActivationID: "act-1", RequestID: "req-1", Tenant: "acme-dev", Namespace: "default",
		Ref:        domain.Ref{Function: "spin", Version: 1},
		Trigger:    domain.Trigger{Type: "http", Source: map[string]any{}},
		DeadlineMS: time.Now().Add(deadline).UnixMilli(),
	}
}

// A function whose caller went away is stopped at once, not at its timeout.
func TestCancelingTheInvocationInterruptsTheFunction(t *testing.T) {
	raw := spinningBundle(t, `export default async function(event, ctx){ for(;;){} }`)
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)

	started := time.Now()
	out := runner.Execute(ctx, raw, spinningRequest(20*time.Second))
	// Interrupted within 100 ms of the cancellation, with room for a slow machine.
	if elapsed := time.Since(started); elapsed > 50*time.Millisecond+100*time.Millisecond {
		t.Fatalf("the function ran for %v after a cancellation at 50 ms", elapsed)
	}
	if out.Status != "error" || out.Error == nil || out.Error.Type != "Canceled" || out.ResolvedCode != cserrors.CSRuntimeException {
		t.Fatalf("outcome of a canceled invocation = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
}

// The deadline of the invocation is still a timeout, and so is a deadline of
// the context: neither is a cancellation.
func TestADeadlineIsATimeoutNotACancellation(t *testing.T) {
	raw := spinningBundle(t, `export default async function(event, ctx){ for(;;){} }`)
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	out := runner.Execute(t.Context(), raw, spinningRequest(60*time.Millisecond))
	if out.Status != "timeout" || out.Error == nil || out.Error.Type != "Timeout" {
		t.Fatalf("outcome at the deadline = %s %+v", out.Status, out.Error)
	}
}

// What a function throws cannot pass for a cancellation.
func TestAnErrorNamedLikeACancellationIsAnException(t *testing.T) {
	raw := spinningBundle(t, `export default async function(event, ctx){ throw new Error("invocation canceled"); }`)
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	out := runner.Execute(t.Context(), raw, spinningRequest(5*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "Exception" {
		t.Fatalf("outcome of a thrown error = %s %+v", out.Status, out.Error)
	}
}

// A function that already returned is not affected by a late cancellation.
func TestCancelingAfterTheFunctionReturnedChangesNothing(t *testing.T) {
	raw := spinningBundle(t, `export default async function(event, ctx){ return { statusCode: 200, body: "done" }; }`)
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	ctx, cancel := context.WithCancel(t.Context())
	out := runner.Execute(ctx, raw, spinningRequest(5*time.Second))
	cancel()
	if out.Status != "success" || out.Result == nil || out.Result.Body != "done" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
}
