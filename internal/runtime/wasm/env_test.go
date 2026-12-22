package wasm

import (
	"testing"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// A module reads the secrets of its version as cs-js does: cs_env_get
// answers the value of a name, an empty one too, and StatusNone for a name
// the version does not have; cs_env_list answers the names, sorted, as a
// JSON array, without their values.
func TestAModuleReadsTheSecretsOfItsVersion(t *testing.T) {
	ctx := rt.WithEnv(t.Context(), map[string]string{"TOKEN": "s3cr3t", "EMPTY": ""})
	g := newGuest()
	token, missing, empty, names := g.buffer(8), g.buffer(8), g.buffer(8), g.buffer(8)
	g.call("cs_env_get", append(g.text("TOKEN"), at(token))...)
	g.call("cs_env_get", append(g.text("MISSING"), at(missing))...)
	g.call("cs_env_get", append(g.text("EMPTY"), at(empty))...)
	g.call("cs_env_list", at(names))
	g.call("cs_env_get", wasmmod.I32Const(65530), wasmmod.I32Const(100), at(g.buffer(8)))
	g.call("cs_env_list", at(0))
	out, mem := g.run(ctx, t, guestRunner(nil, nil), defaultManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	for n, want := range []int32{StatusOK, StatusNone, StatusOK, StatusOK, StatusErrInvalidArg, StatusErrInvalidArg} {
		if got := mem.returned(n); got != int64(want) {
			t.Errorf("call %d returned %d, want %d", n, got, want)
		}
	}
	if value, _ := mem.buf(t, token); value != "s3cr3t" {
		t.Errorf("TOKEN is %q", value)
	}
	if _, none := mem.buf(t, missing); !none {
		t.Error("a name the version does not have answered bytes")
	}
	if _, none := mem.buf(t, empty); !none {
		t.Error("an empty secret answered bytes")
	}
	if list, _ := mem.buf(t, names); list != `["EMPTY","TOKEN"]` {
		t.Errorf("the names are %s", list)
	}
}

// A secret a module logs is taken out of the line, as in every runtime.
func TestASecretAModuleLogsIsRedacted(t *testing.T) {
	ctx := rt.WithEnv(t.Context(), map[string]string{"TOKEN": "s3cr3t"})
	g := newGuest()
	token := g.buffer(8)
	g.call("cs_env_get", append(g.text("TOKEN"), at(token))...)
	// The line is the 6 bytes of the value the host wrote: log what the
	// descriptor points at.
	g.mod.Handle = append(g.mod.Handle, logBuffer(g, token)...)
	out, _ := g.run(ctx, t, guestRunner(nil, nil), defaultManifest())
	if out.Status != "success" || len(out.Logs) != 1 || out.Logs[0] != "[info] [redacted]" {
		t.Fatalf("status = %s, logs = %q", out.Status, out.Logs)
	}
}

// logBuffer is the body that logs, at info, the bytes the buffer descriptor
// at addr describes.
func logBuffer(g *guest, addr int32) []byte {
	fn := len(g.mod.Imports)
	g.mod.Imports = append(g.mod.Imports, importOf("cs_log_write"))
	body := wasmmod.I32Const(0)
	body = append(body, wasmmod.I32Const(addr)...)
	body = append(body, 0x28, 0x02, 0x00) // i32.load: the address
	body = append(body, wasmmod.I32Const(addr+4)...)
	body = append(body, 0x28, 0x02, 0x00) // i32.load: the length
	body = append(body, wasmmod.Call(fn)...)
	return append(body, 0x1a) // drop the status
}
