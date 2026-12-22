package wasm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// buildFetchModule returns a module whose handle fetches what requestJSON
// says and returns what the fetch returned: the response envelope, or
// nothing when the fetch failed.
func buildFetchModule(t *testing.T, requestJSON []byte) []byte {
	t.Helper()
	b := &wasmBuilder{}
	tAlloc := b.addType([]byte{valI32}, []byte{valI32})
	tHandle := b.addType([]byte{valI32, valI32}, []byte{valI64})
	tFetch := b.addType([]byte{valI32, valI32}, []byte{valI64})
	fetchImp := b.addImport(hostName, exportHTTPFetch, tFetch)
	b.dataBuf = requestJSON
	b.memMin = 1
	allocIdx := b.addFunc(tAlloc, allocBumpBody(4096))
	body := []byte{opI32Const}
	body = append(body, sleb128i32(0)...)
	body = append(body, opI32Const)
	body = append(body, sleb128i32(int32(len(requestJSON)))...)
	body = append(body, opCall)
	body = append(body, uleb128(fetchImp)...)
	handleIdx := b.addFunc(tHandle, body)
	b.addExport("memory", exportMem, 0)
	b.addExport("cs_alloc", exportFunc, allocIdx)
	b.addExport("handle", exportFunc, handleIdx)
	return b.build()
}

// A fetch may take as long as http.timeoutMs of the manifest allows, beyond
// five seconds too.
func TestAModuleFetchMayTakeAsLongAsTheManifestAllows(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5500 * time.Millisecond):
			_, _ = w.Write([]byte("late"))
		}
	}))
	defer srv.Close()
	requestJSON, err := json.Marshal(map[string]any{"url": srv.URL + "/slow"})
	if err != nil {
		t.Fatal(err)
	}
	manifest := defaultManifest()
	manifest.Limits.TimeoutMS = 10000
	manifest.Capabilities.HTTP.TimeoutMS = 8000
	r := NewRunner(nil, nil, 0, 0, 0).applyOptions(disablePrivateIPCheck())
	out := r.Execute(context.Background(), buildWasmBundle(t, buildFetchModule(t, requestJSON), manifest), invocation(10*time.Second))
	if out.Status != "success" || out.Result == nil || !strings.Contains(out.Result.Body, `"status":200`) {
		t.Fatalf("a fetch of 5.5 s under http.timeoutMs 8000 = %s %+v %+v", out.Status, out.Error, out.Result)
	}
}
