package wasm

import (
	"context"
	"strings"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// panickingKV fails as a broken provider would: it panics.
type panickingKV struct{ *rt.MemoryKV }

func (panickingKV) Get(context.Context, string, string) (string, error) {
	var m map[string]string
	m["boom"] = "x" //nolint:staticcheck // SA5000: the provider panics on purpose, as a broken one would
	return "", nil
}

// A panic in a host function fails the invocation with RuntimePanic and a
// message that gives nothing of the runtime away, such as its stack.
func TestAPanicOfAHostFunctionFailsTheModule(t *testing.T) {
	r := NewRunner(panickingKV{rt.NewMemoryKV()}, nil, 0, 0, 0)
	out := r.Execute(context.Background(), buildWasmBundle(t, buildKVModule(t), defaultManifest()), invocation(2*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "RuntimePanic" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	if strings.Contains(out.Error.Message, "nil map") || strings.Contains(out.Error.Message, "goroutine") {
		t.Fatalf("the message gives the runtime away: %q", out.Error.Message)
	}
}
