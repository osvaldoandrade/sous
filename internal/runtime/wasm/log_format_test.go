package wasm

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// buildLogModule returns a module whose handle writes msg to the log at
// level, through cs_log_write, and answers nothing.
func buildLogModule(t *testing.T, level int32, msg string) []byte {
	t.Helper()
	b := &wasmBuilder{}
	tAlloc := b.addType([]byte{valI32}, []byte{valI32})
	tHandle := b.addType([]byte{valI32, valI32}, []byte{valI64})
	tLog := b.addType([]byte{valI32, valI32, valI32}, []byte{valI32})
	logImp := b.addImport(hostName, exportLogWrite, tLog)
	b.dataBuf = []byte(msg)
	b.memMin = 1
	allocIdx := b.addFunc(tAlloc, allocBumpBody(4096))
	var body []byte
	for _, v := range []int32{level, 0, int32(len(msg))} {
		body = append(body, opI32Const)
		body = append(body, sleb128i32(v)...)
	}
	body = append(body, opCall)
	body = append(body, uleb128(logImp)...)
	body = append(body, 0x1A) // drop the status
	body = append(body, constReturnHandleBody(0, 0)...)
	handleIdx := b.addFunc(tHandle, body)
	b.addExport("memory", exportMem, 0)
	b.addExport("cs_alloc", exportFunc, allocIdx)
	b.addExport("handle", exportFunc, handleIdx)
	return b.build()
}

// A module and a cs-js function that log the same text at the same level
// write the same line, with the secrets of the version taken out.
func TestCsWasmLogsAsCsJSDoes(t *testing.T) {
	ctx := rt.WithEnv(t.Context(), map[string]string{"TOKEN": "s3cr3t-value"})
	for _, tc := range []struct {
		level int32
		name  string
		msg   string
		want  string
	}{
		{0, "info", "reading counter", "[info] reading counter"},
		{1, "warn", "token s3cr3t-value", "[warn] token [redacted]"},
		{2, "error", `{"n":1}`, `[error] {"n":1}`},
	} {
		module := buildLogModule(t, tc.level, tc.msg)
		fromWasm := NewRunner(rt.NewMemoryKV(), rt.NopCodeQ{}, 0, 0, 0).Execute(ctx, buildWasmBundle(t, module, defaultManifest()), invocation(2*time.Second))

		manifest := defaultManifest()
		manifest.Runtime, manifest.Entry = domain.RuntimeCSJS, "function.js"
		raw, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		source, err := json.Marshal(tc.msg)
		if err != nil {
			t.Fatal(err)
		}
		js, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": raw, "function.js": []byte("export default function () { cs.log." + tc.name + "(" + string(source) + ") }")})
		if err != nil {
			t.Fatal(err)
		}
		fromJS := rt.NewRunner(rt.NewMemoryKV(), rt.NopCodeQ{}, 0, 0, 0).Execute(ctx, js, invocation(2*time.Second))

		want := []string{tc.want}
		if fromWasm.Status != "success" || fromJS.Status != "success" || !slices.Equal(fromWasm.Logs, want) || !slices.Equal(fromJS.Logs, want) {
			t.Errorf("cs-wasm logged %q (%s), cs-js %q (%s), want %q", fromWasm.Logs, fromWasm.Status, fromJS.Logs, fromJS.Status, want)
		}
	}
}
