// Package examples holds functions to start from. The test runs each one
// with its event.json and compares the answer with its expected.json.
package examples

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
)

func run(t *testing.T, dir string) runtime.ExecutionOutput {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest domain.Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	if err := manifest.Validate(); err != nil {
		t.Fatalf("manifest: %v", err)
	}
	entry := bundle.EntryFile(manifest.Runtime)
	code, err := os.ReadFile(filepath.Join(dir, entry))
	if err != nil {
		t.Fatal(err)
	}
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": raw, entry: code})
	if err != nil {
		t.Fatal(err)
	}
	var event map[string]any
	if raw, err := os.ReadFile(filepath.Join(dir, "event.json")); err == nil {
		if err := json.Unmarshal(raw, &event); err != nil {
			t.Fatal(err)
		}
	}
	req := domain.InvocationRequest{
		ActivationID: "act-example", RequestID: "req-example", Tenant: "acme", Namespace: "default",
		Ref:        domain.Ref{Function: filepath.Base(dir), Alias: "prod"},
		Trigger:    domain.Trigger{Type: "api", Source: map[string]any{}},
		Principal:  domain.Principal{Sub: "user:example", Roles: []string{"role:app"}},
		DeadlineMS: time.Now().Add(time.Duration(manifest.Limits.TimeoutMS) * time.Millisecond).UnixMilli(),
		Event:      event,
	}
	const maxResult, maxError, maxLog = 256 * 1024, 64 * 1024, 1024 * 1024
	kv, codeq := runtime.NewMemoryKV(), runtime.NopCodeQ{}
	switch manifest.Runtime {
	case domain.RuntimeCSPython:
		if _, err := exec.LookPath("python3"); err != nil {
			t.Skip("python3 is not installed")
		}
		return python.NewRunner(kv, codeq, maxResult, maxError, maxLog).Execute(t.Context(), b, req)
	case domain.RuntimeCSWASM:
		return wasm.NewRunner(kv, codeq, maxResult, maxError, maxLog).Execute(t.Context(), b, req)
	default:
		return runtime.NewRunner(kv, codeq, maxResult, maxError, maxLog).Execute(t.Context(), b, req)
	}
}

func TestEveryExampleAnswersAsExpected(t *testing.T) {
	dirs, err := filepath.Glob("*/manifest.json")
	if err != nil || len(dirs) == 0 {
		t.Fatalf("no examples: %v", err)
	}
	for _, m := range dirs {
		dir := filepath.Dir(m)
		t.Run(dir, func(t *testing.T) {
			var want domain.FunctionResponse
			raw, err := os.ReadFile(filepath.Join(dir, "expected.json"))
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(raw, &want); err != nil {
				t.Fatal(err)
			}
			out := run(t, dir)
			if out.Status != "success" {
				t.Fatalf("%s: %+v", out.Status, out.Error)
			}
			if out.Result.StatusCode != want.StatusCode || out.Result.Body != want.Body {
				t.Fatalf("answered %d %q, want %d %q", out.Result.StatusCode, out.Result.Body, want.StatusCode, want.Body)
			}
			if len(out.Logs) == 0 && dir != "counter" {
				t.Fatal("wrote no log line")
			}
		})
	}
}
