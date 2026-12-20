package wasm

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

// buildStaticResponseModule returns a module whose handle returns response,
// baked into its memory at offset 0.
func buildStaticResponseModule(t *testing.T, response []byte) []byte {
	t.Helper()
	b := &wasmBuilder{}
	tAlloc := b.addType([]byte{valI32}, []byte{valI32})
	tHandle := b.addType([]byte{valI32, valI32}, []byte{valI64})
	allocIdx := b.addFunc(tAlloc, allocBumpBody(32768))
	b.dataBuf = response
	b.memMin = 1
	handleIdx := b.addFunc(tHandle, constReturnHandleBody(0, int32(len(response))))
	b.addExport("memory", exportMem, 0)
	b.addExport("cs_alloc", exportFunc, allocIdx)
	b.addExport("handle", exportFunc, handleIdx)
	return b.build()
}

// A result larger than the cap is cut to it, as it is stored: encoded as
// JSON. What is cut is the end of the body, and the cut is reported.
func TestTheResultOfAModuleIsCutToItsCap(t *testing.T) {
	const maxResult = 512
	body := strings.Repeat("<", 2000) // each "<" takes six bytes encoded
	response, err := json.Marshal(map[string]any{"statusCode": 201, "headers": map[string]string{"x-kept": "yes"}, "body": body})
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(nil, nil, maxResult, 0, 0)
	out := r.Execute(context.Background(), buildWasmBundle(t, buildStaticResponseModule(t, response), defaultManifest()), invocation(2*time.Second))
	if out.Status != "success" || out.Result == nil {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	encoded, err := json.Marshal(out.Result)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > maxResult {
		t.Fatalf("the result takes %d bytes encoded, more than its cap of %d", len(encoded), maxResult)
	}
	if !out.Truncated {
		t.Fatal("the result was cut and the outcome does not say so")
	}
	if out.Result.Body == "" || !strings.HasPrefix(body, out.Result.Body) {
		t.Fatalf("the body must be cut at its end, got %d bytes", len(out.Result.Body))
	}
	if out.Result.StatusCode != http.StatusCreated || out.Result.Headers["x-kept"] != "yes" {
		t.Fatalf("the status and headers must be kept: %+v", out.Result)
	}
}
