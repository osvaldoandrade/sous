package wasm

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"testing"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/cadencefake"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// fuzzedImports are the imports that read pointers of the module, in the
// order the fuzz target picks them.
func fuzzedImports() []string {
	return []string{
		exportKVGet2, exportHTTPFetch2, exportEnvGet, exportEnvList, exportLastError,
		exportKVIncr, exportKVSetIf, exportFail, exportInvoke, exportCadenceHeartbeat,
		exportStartWorkflow, exportSignalWorkflow, exportSignalWithStartWorkflow, exportQueryWorkflow,
		exportCancelWorkflow, exportTerminateWorkflow, exportDescribeWorkflow, exportWorkflowResult,
	}
}

// fuzzCadence is a Cadence frontend whose answer follows the details of the
// heartbeat: it asks to cancel the activity for "cancel", fails for "fail",
// and takes any other.
type fuzzCadence struct{}

func (fuzzCadence) RecordActivityTaskHeartbeat(_ context.Context, _, details []byte) (bool, error) {
	switch string(details) {
	case `"cancel"`:
		return true, nil
	case `"fail"`:
		return false, errors.New("the frontend is down")
	}
	return false, nil
}

// refusingTransport fails every request without reaching the network.
type refusingTransport struct{}

func (refusingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("no network in the fuzz target")
}

// The new imports take whatever pointers and bytes a module passes: they
// never panic, but cs_fail, which always ends the invocation with a
// failure; they return a status of the ABI, and a negative one, but that of
// cs_last_error, leaves a last failure that the status classifies; and they
// write the memory of the module only where the call says: the result at
// out, and the bytes the descriptor there points at.
func FuzzTheImportsTakeWhatAModulePasses(f *testing.F) {
	key := []byte("ctr:a")
	f.Add(uint8(0), key, uint32(0), uint32(5), uint32(64), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(1))
	f.Add(uint8(1), []byte(`{"url":"http://example.com/"}`), uint32(0), uint32(29), uint32(64), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(2), []byte("TOKEN"), uint32(0), uint32(5), uint32(64), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(3), []byte{}, uint32(64), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(4), []byte{}, uint32(64), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(5), key, uint32(0), uint32(5), uint32(0), uint32(64), uint32(0), uint32(0), uint32(0), uint32(0), int64(7))
	f.Add(uint8(6), []byte("ctr:a12"), uint32(0), uint32(5), uint32(5), uint32(1), uint32(1), uint32(6), uint32(1), uint32(0), int64(0))
	f.Add(uint8(7), []byte(`{"code":"X","message":"m","retryable":true}`), uint32(0), uint32(43), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(0), key, uint32(65534), uint32(5), uint32(65532), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(6), key, uint32(0), uint32(5), uint32(70000), uint32(4000000000), uint32(1), uint32(65535), uint32(9), uint32(0), int64(0))
	f.Add(uint8(8), []byte(`{"ref":"charge@prod","event":{"n":1}}`), uint32(0), uint32(37), uint32(64), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(9), []byte(`{"step":1}`), uint32(0), uint32(10), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(activityPick+9, []byte(`{"step":1}`), uint32(0), uint32(10), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(activityPick+9, []byte(`"cancel"`), uint32(0), uint32(8), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(activityPick+9, []byte(`"fail"`), uint32(0), uint32(6), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(activityPick+9, []byte(`half way`), uint32(0), uint32(8), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(activityPick+9, []byte{}, uint32(65534), uint32(5), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	start := []byte(`{"domain":"orders","workflowId":"w","workflowType":"T","taskList":"t","executionStartToCloseTimeoutSeconds":1}`)
	f.Add(uint8(10), start, uint32(0), uint32(len(start)), uint32(512), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(11), []byte(`{"domain":"orders","workflowId":"w","signalName":"s"}`), uint32(0), uint32(52), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(13), []byte(`{"domain":"orders","workflowId":"w","queryType":"q"}`), uint32(0), uint32(51), uint32(512), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(16), []byte(`{"domain":"billing","workflowId":"w"}`), uint32(0), uint32(37), uint32(512), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))
	f.Add(uint8(17), []byte(`{"domain":"orders","workflowId":"w"}`), uint32(0), uint32(36), uint32(65534), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), int64(0))

	ctx := context.Background()
	runtime := wazero.NewRuntime(ctx)
	defer func() { _ = runtime.Close(ctx) }()
	compiled, err := runtime.CompileModule(ctx, wasmmod.Module{Handle: wasmmod.ReturnEmpty}.Build())
	if err != nil {
		f.Fatal(err)
	}

	f.Fuzz(func(t *testing.T, pick uint8, data []byte, a, b, c, d, e, g, h, i uint32, by int64) {
		mod, err := runtime.InstantiateModule(ctx, compiled, wazero.NewModuleConfig().WithName(""))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = mod.Close(ctx) }()
		mem := mod.Memory()
		mem.Write(0, data[:min(len(data), wasmmod.AllocBase)])
		before, _ := mem.Read(0, mem.Size())
		before = bytes.Clone(before)

		bridge := fuzzBridge(ctx, pick >= activityPick)
		bridge.SetAlloc(mod.ExportedFunction("cs_alloc"))
		names := fuzzedImports()
		name := names[int(pick%activityPick)%len(names)]
		stack := []uint64{uint64(a), uint64(b), uint64(c), uint64(d), uint64(e), uint64(g), uint64(h), uint64(i)}
		if name == exportKVIncr {
			stack[2], stack[3], stack[4] = api.EncodeI64(by), uint64(c), uint64(d)
		}
		code, ended := callImport(ctx, bridge, name, mod, slices.Clone(stack))

		if name == exportFail {
			checkGuestFailure(t, ended)
			return
		}
		if ended != nil {
			t.Fatalf("%s panicked with %v", name, ended)
		}
		if !slices.Contains(slices.Collect(maps.Values(Statuses())), code) {
			t.Fatalf("%s returned %d, not a status of the ABI", name, code)
		}
		// cs_last_error keeps the last failure as it was, even when it fails.
		if code < 0 && name != exportLastError {
			last := bridge.lastFailure()
			if last == nil || last.Code == "" || statusOfCode(last.Code) != code {
				t.Fatalf("%s returned %d and left the last failure %+v", name, code, last)
			}
		}
		after, _ := mem.Read(0, mem.Size())
		checkWrites(t, name, code, stack, before, after)
	})
}

// activityPick is the pick from which the invocation of the fuzz target is a
// Cadence activity, whose heartbeats reach Cadence; below it, it is a call of
// the API, whose heartbeats are refused. The import is picked the same way
// in both halves.
const activityPick uint8 = 128

// fuzzBridge is the bridge of an invocation that may read and write keys
// under ctr:, has two secrets, and whose requests never leave the process;
// a Cadence activity when asActivity says so.
func fuzzBridge(ctx context.Context, asActivity bool) *hostBridge {
	kv := rt.NewMemoryKV()
	_ = kv.Set(ctx, "t_abc123", "ctr:a", "1", 0)
	ctx = rt.WithEnv(ctx, map[string]string{"TOKEN": "s3cr3t", "EMPTY": ""})
	caps := atomicManifest().Capabilities
	caps.HTTP.AllowHosts = []string{"example.com"}
	caps.Invoke = &domain.ManifestInvokeCaps{Functions: []string{"charge"}}
	caps.Cadence = &domain.ManifestCadenceCaps{Domains: []string{"orders"}}
	invoker := &callsInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "success", Result: &domain.FunctionResponse{StatusCode: 200, Body: "ok"}}}
	workflows := &cadencefake.Workflows{
		Run: domain.WorkflowRun{WorkflowID: "w", RunID: "r"}, Answer: []byte(`{"state":1}`),
		Description: domain.WorkflowDescription{WorkflowID: "w", RunID: "r", Status: domain.WorkflowOpen}, Result: []byte(`"done"`),
	}
	services := rt.Services{
		KV: kv, CodeQ: rt.NopCodeQ{}, Cadence: fuzzCadence{}, Workflows: workflows, HTTP: &http.Client{Transport: refusingTransport{}},
		Invoker: invoker, MaxLogBytes: rt.DefaultMaxLogBytes,
	}
	request := invocation(0)
	if asActivity {
		request = activity(0)
	}
	return &hostBridge{host: rt.NewHost(ctx, services, caps, request)}
}

// callImport calls the host function of the import name as the module would,
// and returns the status it returned, or what it panicked with.
func callImport(ctx context.Context, b *hostBridge, name string, mod api.Module, stack []uint64) (code int32, ended any) {
	defer func() { ended = recover() }()
	fn := map[string]func(context.Context, api.Module, []uint64){
		exportKVGet2: b.kvGet2, exportHTTPFetch2: b.httpFetch2, exportEnvGet: b.envGet, exportEnvList: b.envList,
		exportLastError: b.lastError, exportKVIncr: b.kvIncr, exportKVSetIf: b.kvSetIf, exportFail: b.fail,
		exportInvoke: b.invoke, exportCadenceHeartbeat: b.cadenceHeartbeat,
		exportStartWorkflow: b.startWorkflow, exportSignalWorkflow: b.signalWorkflow, exportSignalWithStartWorkflow: b.signalWithStartWorkflow,
		exportQueryWorkflow: b.queryWorkflow, exportCancelWorkflow: b.cancelWorkflow, exportTerminateWorkflow: b.terminateWorkflow,
		exportDescribeWorkflow: b.describeWorkflow, exportWorkflowResult: b.workflowResult,
	}[name]
	fn(ctx, mod, stack)
	return api.DecodeI32(stack[0]), nil
}

// checkGuestFailure checks what cs_fail ended the invocation with: the
// failure the module chose, or a validation failure.
func checkGuestFailure(t *testing.T, ended any) {
	t.Helper()
	failure, ok := ended.(*guestFailure)
	if !ok {
		t.Fatalf("cs_fail ended with %v", ended)
	}
	var chosen *rt.FunctionError
	var coded *cserrors.CSError
	switch {
	case errors.As(failure.err, &chosen):
		if err := domain.ValidateFunctionErrorCode(chosen.Code); err != nil {
			t.Fatalf("cs_fail took the code %q: %v", chosen.Code, err)
		}
	case errors.As(failure.err, &coded) && coded.Code == cserrors.CSValidationFailed:
	default:
		t.Fatalf("cs_fail ended with %v", failure.err)
	}
}

// checkWrites checks that the call wrote the memory of the module only
// where it says it does.
func checkWrites(t *testing.T, name string, code int32, stack []uint64, before, after []byte) {
	t.Helper()
	var allowed [][2]uint64
	out := map[string]uint64{
		exportKVGet2: stack[2], exportHTTPFetch2: stack[2], exportEnvGet: stack[2], exportEnvList: stack[0], exportLastError: stack[0],
		exportKVIncr: stack[4], exportInvoke: stack[2],
		exportStartWorkflow: stack[2], exportSignalWithStartWorkflow: stack[2], exportQueryWorkflow: stack[2],
		exportDescribeWorkflow: stack[2], exportWorkflowResult: stack[2],
	}
	if at, ok := out[name]; ok {
		allowed = append(allowed, [2]uint64{at, at + bufSize})
		if code == StatusOK && name != exportKVIncr {
			ptr, length := uint64(le32(after, at)), uint64(le32(after, at+4))
			if ptr+length > uint64(len(after)) {
				t.Fatalf("%s answered %d bytes at %d, beyond the memory", name, length, ptr)
			}
			allowed = append(allowed, [2]uint64{ptr, ptr + length})
		}
	}
	for addr := range before {
		if before[addr] == after[addr] {
			continue
		}
		if !slices.ContainsFunc(allowed, func(r [2]uint64) bool { return uint64(addr) >= r[0] && uint64(addr) < r[1] }) {
			t.Fatalf("%s wrote at %d, outside %v", name, addr, allowed)
		}
	}
}

func le32(memory []byte, at uint64) uint32 {
	if at+4 > uint64(len(memory)) {
		return 0
	}
	return uint32(memory[at]) | uint32(memory[at+1])<<8 | uint32(memory[at+2])<<16 | uint32(memory[at+3])<<24
}
