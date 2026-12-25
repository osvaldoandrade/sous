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
// e2e:, and calls of the functions callable names.
func wasmManifest(callable ...string) string {
	invoke := ""
	if len(callable) > 0 {
		listed, _ := json.Marshal(callable)
		invoke = `,"invoke":{"functions":` + string(listed) + `}`
	}
	return `{"schema":"cs.function.script.v1","runtime":"cs-wasm","entry":"module.wasm","handler":"default",
 "limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":8},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del","incr","setIf"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}` + invoke + `}}`
}

// publishWasm publishes module as name under the alias prod, with a
// manifest that lets it call the functions callable names.
func (in *installation) publishWasm(name string, module []byte, callable ...string) {
	in.t.Helper()
	encode := base64.StdEncoding.EncodeToString
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name, "runtime": "cs-wasm", "entry": "module.wasm"}, nil)
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"module.wasm": encode(module), "manifest.json": encode([]byte(wasmManifest(callable...)))},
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
		{Name: "cs_invoke", Params: []wasmmod.ValueType{i32, i32, i32}, Results: []wasmmod.ValueType{i32}},
		{Name: "cs_last_error", Params: []wasmmod.ValueType{i32}, Results: []wasmmod.ValueType{i32}},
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
	return wasmmod.Module{Imports: wasmImports(), Data: []byte(key), Handle: slices.Concat(
		wasmmod.I32Const(0), wasmmod.I32Const(int32(len(key))), wasmmod.I32Const(out),
		wasmmod.Call(1), trapUnlessZero, answerBuffer(out),
	)}.Build()
}

// answerBuffer is the body that answers the bytes the buffer descriptor at
// out describes: (ptr << 32) | len.
func answerBuffer(out int32) []byte {
	load := []byte{0x28, 0x02, 0x00, 0xad} // i32.load; i64.extend_i32_u
	return slices.Concat(
		wasmmod.I32Const(out), load, wasmmod.I64Const(32), []byte{0x86}, // i64.shl
		wasmmod.I32Const(out+4), load, []byte{0x84}, // i64.or
	)
}

// calling is a module that calls a function with cs_invoke and answers what
// it answered.
func calling(request string) []byte {
	const out = 1024
	return wasmmod.Module{Imports: wasmImports(), Data: []byte(request), Handle: slices.Concat(
		wasmmod.I32Const(0), wasmmod.I32Const(int32(len(request))), wasmmod.I32Const(out),
		wasmmod.Call(3), trapUnlessZero, answerBuffer(out),
	)}.Build()
}

// explaining is a module that calls a function with cs_invoke and answers
// what cs_last_error says of the call, which must fail.
func explaining(request string) []byte {
	const out, last = 1024, 1032
	return wasmmod.Module{Imports: wasmImports(), Data: []byte(request), Handle: slices.Concat(
		wasmmod.I32Const(0), wasmmod.I32Const(int32(len(request))), wasmmod.I32Const(out),
		wasmmod.Call(3), []byte{0x45}, trapUnlessZero, // i32.eqz: trap when the call succeeded
		wasmmod.I32Const(last), wasmmod.Call(4), trapUnlessZero, answerBuffer(last),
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
// process of its own and in the invoker: its increments of one counter at
// once, through cs_kv_incr, all count in CefasDB; cs_kv_get2 reads the
// counter back; a failure it chose with cs_fail reaches the caller of the
// API with its code and its word on retrying; and with cs_invoke it calls
// another function, whose answer it gets through its buffer, and whose
// failure cs_last_error explains with the failure that function chose.
func TestAWebAssemblyFunctionUsesTheHostOnTheRealStack(t *testing.T) {
	for mode, setups := range map[string][]setup{"a process per function": nil, "in the invoker": {inPlace}} {
		t.Run(mode, func(t *testing.T) { useTheHost(t, install(t, setups...)) })
	}
}

func useTheHost(t *testing.T, in *installation) {
	suffix := fmt.Sprint(time.Now().UnixNano())
	counter := "e2e:wasm-" + suffix
	// Every run has functions of its own: the tenant keeps those of earlier
	// runs.
	count, read, fail := "wasm-count-"+suffix, "wasm-read-"+suffix, "wasm-fail-"+suffix
	call, callFail := "wasm-call-"+suffix, "wasm-call-fail-"+suffix
	in.publishWasm(count, counting(counter))
	in.publishWasm(read, reading(counter))
	in.publishWasm(fail, failing(`{"code":"WASM_DECLINED","message":"declined by the module","retryable":false}`))
	in.publishWasm(call, calling(`{"ref":"`+read+`@prod"}`), read)
	in.publishWasm(callFail, explaining(`{"ref":"`+fail+`@prod"}`), fail)

	const calls = 24
	var wg sync.WaitGroup
	for range calls {
		wg.Go(func() {
			if status, err := in.invokeStatus(count); err != nil || status != "success" {
				t.Errorf("%s: %s %v", count, status, err)
			}
		})
	}
	wg.Wait()
	if got := in.invoke(read, map[string]any{}); got != strconv.Itoa(calls) {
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
	in.api(http.StatusOK, http.MethodPost, in.functionPath(fail)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}}, &failed)
	if failed.Status != "error" || failed.Error.Type != "Exception" || failed.Error.Code != "WASM_DECLINED" || failed.Error.Message != "declined by the module" ||
		failed.Error.Retryable == nil || *failed.Error.Retryable {
		t.Errorf("wasm-fail answered %+v", failed)
	}

	if got := in.invoke(call, map[string]any{}); got != strconv.Itoa(calls) {
		t.Errorf("wasm-call answered %q, what wasm-read answers is %d", got, calls)
	}
	var last struct {
		Code          string `json:"code"`
		Retryable     *bool  `json:"retryable"`
		FunctionError *struct {
			Code      string `json:"code"`
			Message   string `json:"message"`
			Retryable *bool  `json:"retryable"`
		} `json:"functionError"`
	}
	explained := in.invoke(callFail, map[string]any{})
	if err := json.Unmarshal([]byte(explained), &last); err != nil {
		t.Fatalf("wasm-call-fail answered %q: %v", explained, err)
	}
	if chosen := last.FunctionError; last.Code != "CS_INVOKE_FAILED" || last.Retryable == nil || *last.Retryable ||
		chosen == nil || chosen.Code != "WASM_DECLINED" || chosen.Message != "declined by the module" || chosen.Retryable == nil || *chosen.Retryable {
		t.Errorf("cs_last_error of the failed call is %s", explained)
	}
}
