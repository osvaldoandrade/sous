//go:build stack

package stack

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// wasmManifest grants a WebAssembly function every op on the keys under
// e2e:.
const wasmManifest = `{"schema":"cs.function.script.v1","runtime":"cs-wasm","entry":"module.wasm","handler":"default",
 "limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":8},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del","incr","setIf"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}}}`

// publishWasm publishes module as name under the alias prod.
func (in *installation) publishWasm(name string, module []byte) {
	in.t.Helper()
	encode := base64.StdEncoding.EncodeToString
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"module.wasm": encode(module), "manifest.json": encode([]byte(wasmManifest))},
	}, &draft)
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": "prod",
		"config": map[string]any{"timeout_ms": 5000, "max_concurrency": 8, "authz": map[string]any{
			"invoke_http_roles": []string{"cs:function:invoke:http", "cs:function:invoke:api"},
		}},
	}, nil)
}

// The imports these modules make, in the order of their indices.
func wasmImports() []wasmmod.Import {
	i32, i64 := wasmmod.I32, wasmmod.I64
	return []wasmmod.Import{
		{Name: "cs_kv_incr", Params: []wasmmod.ValueType{i32, i32, i64, i32, i32}, Results: []wasmmod.ValueType{i32}},
		{Name: "cs_kv_get2", Params: []wasmmod.ValueType{i32, i32, i32}, Results: []wasmmod.ValueType{i32}},
		{Name: "cs_fail", Params: []wasmmod.ValueType{i32, i32}},
	}
}

// trapUnlessZero is the body that traps when the status on the stack is
// not 0.
var trapUnlessZero = []byte{0x04, 0x40, 0x00, 0x0b} // if; unreachable; end

// counting is a module that adds one to key with cs_kv_incr and answers
// nothing.
func counting(key string) []byte {
	return wasmmod.Module{Imports: wasmImports(), Data: []byte(key), Handle: slices.Concat(
		wasmmod.I32Const(0), wasmmod.I32Const(int32(len(key))), wasmmod.I64Const(1), wasmmod.I32Const(0),
		wasmmod.I32Const(1024), // the sum
		wasmmod.Call(0), trapUnlessZero, wasmmod.ReturnEmpty,
	)}.Build()
}

// reading is a module that answers the value of key, read with cs_kv_get2.
func reading(key string) []byte {
	const out = 1024
	load := []byte{0x28, 0x02, 0x00, 0xad} // i32.load; i64.extend_i32_u
	return wasmmod.Module{Imports: wasmImports(), Data: []byte(key), Handle: slices.Concat(
		wasmmod.I32Const(0), wasmmod.I32Const(int32(len(key))), wasmmod.I32Const(out),
		wasmmod.Call(1), trapUnlessZero,
		// (ptr << 32) | len, from the buffer descriptor at out.
		wasmmod.I32Const(out), load, wasmmod.I64Const(32), []byte{0x86}, // i64.shl
		wasmmod.I32Const(out+4), load, []byte{0x84}, // i64.or
	)}.Build()
}

// failing is a module that fails with failure, through cs_fail.
func failing(failure string) []byte {
	return wasmmod.Module{Imports: wasmImports(), Data: []byte(failure), Handle: slices.Concat(
		wasmmod.I32Const(0), wasmmod.I32Const(int32(len(failure))), wasmmod.Call(2), wasmmod.ReturnEmpty,
	)}.Build()
}

// invokeStatus runs a function now and returns the status of the
// invocation; it may be called from any goroutine.
func (in *installation) invokeStatus(name string) (string, error) {
	raw, err := json.Marshal(map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequest(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(name)+":invoke", bytes.NewReader(raw))
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+in.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	var got struct {
		Status string `json:"status"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(answer, &got) != nil {
		return "", fmt.Errorf("%d %s", resp.StatusCode, answer)
	}
	return got.Status, nil
}

// A WebAssembly function uses the host on the real stack, in a function
// process of its own: its increments of one counter at once, through
// cs_kv_incr, all count in CefasDB; cs_kv_get2 reads the counter back; and a
// failure it chose with cs_fail reaches the caller of the API with its code
// and its word on retrying.
func TestAWebAssemblyFunctionUsesTheHostOnTheRealStack(t *testing.T) {
	in := install(t)
	counter := fmt.Sprintf("e2e:wasm-%d", time.Now().UnixNano())
	in.publishWasm("wasm-count", counting(counter))
	in.publishWasm("wasm-read", reading(counter))
	in.publishWasm("wasm-fail", failing(`{"code":"WASM_DECLINED","message":"declined by the module","retryable":false}`))

	const calls = 24
	var wg sync.WaitGroup
	for range calls {
		wg.Go(func() {
			if status, err := in.invokeStatus("wasm-count"); err != nil || status != "success" {
				t.Errorf("wasm-count: %s %v", status, err)
			}
		})
	}
	wg.Wait()
	if got := in.invoke("wasm-read", map[string]any{}); got != strconv.Itoa(calls) {
		t.Errorf("the counter is %q after %d increments", got, calls)
	}

	var failed struct {
		Status string `json:"status"`
		Error  struct {
			Type      string `json:"type"`
			Message   string `json:"message"`
			Code      string `json:"code"`
			Retryable *bool  `json:"retryable"`
		} `json:"error"`
	}
	in.api(http.StatusOK, http.MethodPost, in.functionPath("wasm-fail")+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}}, &failed)
	if failed.Status != "error" || failed.Error.Type != "Exception" || failed.Error.Code != "WASM_DECLINED" || failed.Error.Message != "declined by the module" ||
		failed.Error.Retryable == nil || *failed.Error.Retryable {
		t.Errorf("wasm-fail answered %+v", failed)
	}
}
