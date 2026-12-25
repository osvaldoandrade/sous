package parity

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

var update = flag.Bool("update", false, "write the modules of the cs-wasm fixtures from their source")

// The functions of the fixtures for cs-wasm are modules: module.wasm next to
// the fixture, built from their source in this file, as a module in .wat
// would be built by wat2wasm. They are kept built, so that a fixture is
// data any runner of the matrix can load; this test fails when one is not
// what its source builds. go test ./internal/runtime/parity -run TestTheWasmFixturesAreBuiltFromTheirSource -update
// writes them.
func TestTheWasmFixturesAreBuiltFromTheirSource(t *testing.T) {
	dir := fixturesDir(t)
	sources := make([]string, 0, len(guests))
	for name := range guests {
		sources = append(sources, name)
	}
	slices.Sort(sources)
	for _, name := range sources {
		path := filepath.Join(dir, name, "module.wasm")
		want := guests[name]()
		if *update {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil { //nolint:gosec // G301: fixtures of the repository
				t.Fatal(err)
			}
			if err := os.WriteFile(path, want, 0o644); err != nil { //nolint:gosec // G306: fixtures of the repository
				t.Fatal(err)
			}
		}
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s is not what its source builds: run go test ./internal/runtime/parity -run TestTheWasmFixturesAreBuiltFromTheirSource -update", path)
		}
	}

	fxs, err := LoadFixtures(dir)
	if err != nil {
		t.Fatal(err)
	}
	var named []string
	for _, fx := range fxs {
		if path, ok := fx.FilesFrom["cs-wasm"]["module.wasm"]; ok {
			named = append(named, fx.Name)
			if path != fx.Name+"/module.wasm" {
				t.Errorf("%s: the module is %s, not %s/module.wasm", fx.Name, path, fx.Name)
			}
		}
	}
	if !slices.Equal(named, sources) {
		t.Errorf("the fixtures name the modules of %v, this file has the source of %v", named, sources)
	}
}

// guests are the sources of the modules of the fixtures, by fixture. Each
// does what the function of the fixture in cs-js and cs-python does.
var guests = map[string]func() []byte{
	"response-json": func() []byte {
		return newGuest().answer(`{"ok":true}`)
	},
	"response-empty": func() []byte {
		return newGuest().answerNothing()
	},
	"response-http": func() []byte {
		return newGuest().answer(`{"statusCode":201,"headers":{"x-parity":"1"},"body":"created"}`)
	},
	"log-emission": func() []byte {
		g := newGuest()
		for level, msg := range []string{"parity-info", "parity-warn", "parity-error"} {
			g.call("cs_log_write", wasmmod.I32Const(int32(level)), g.text(msg)).drop()
		}
		return g.answer(`{"statusCode":200,"body":"ok"}`)
	},
	"function-error": func() []byte {
		g := newGuest()
		g.call("cs_fail", g.text(`{"code":"ORDER_MISSING","message":"no such order","retryable":false}`))
		return g.answerNothing()
	},
	"kv-incr": func() []byte {
		g := newGuest()
		key := g.text("ctr:n")
		g.call("cs_kv_incr", key, wasmmod.I64Const(2), wasmmod.I32Const(0), wasmmod.I32Const(sum)).expect(0, `{"step":1}`)
		g.call("cs_kv_incr", key, wasmmod.I64Const(3), wasmmod.I32Const(0), wasmmod.I32Const(sum)).expect(0, `{"step":2}`)
		g.call("cs_kv_get2", key, wasmmod.I32Const(buf)).expect(0, `{"step":3}`)
		return g.answerBuffer(buf)
	},
	"kv-set-if": func() []byte {
		g := newGuest()
		key := g.text("ctr:lock")
		setIf := func(value string, condition int32, expected string, wrote int32, step string) {
			g.call("cs_kv_set_if", key, g.text(value), wasmmod.I32Const(condition), g.text(expected), wasmmod.I32Const(0)).expect(wrote, step)
		}
		setIf(`"first"`, 0, "", 0, `{"step":1}`)
		setIf(`"second"`, 0, "", 1, `{"step":2}`)
		setIf(`"third"`, 1, `"first"`, 0, `{"step":3}`)
		setIf(`"fourth"`, 1, `"first"`, 1, `{"step":4}`)
		g.call("cs_kv_get2", key, wasmmod.I32Const(buf)).expect(0, `{"step":5}`)
		return g.answerBuffer(buf)
	},
	"env-secrets": func() []byte {
		g := newGuest()
		g.call("cs_env_get", g.text("API_KEY"), wasmmod.I32Const(buf)).expect(0, `{"step":1}`)
		g.call("cs_log_write", wasmmod.I32Const(0), g.load(buf), g.load(buf+4)).drop()
		g.call("cs_env_get", g.text("NOPE"), wasmmod.I32Const(buf)).expect(1, `{"step":2}`)
		g.call("cs_env_list", wasmmod.I32Const(buf)).expect(0, `{"step":3}`)
		return g.answerBuffer(buf)
	},
	"capability-refused": func() []byte {
		g := newGuest()
		g.call("cs_kv_get2", g.text("forbidden:key"), wasmmod.I32Const(buf)).expect(-2, `{"step":1}`)
		g.call("cs_last_error", wasmmod.I32Const(buf)).expect(0, `{"step":2}`)
		return g.answerBuffer(buf)
	},
	"heartbeat-refused": func() []byte {
		g := newGuest()
		g.call("cs_cadence_heartbeat", g.text(`{"step":1}`)).expect(-2, `{"step":1}`)
		g.call("cs_last_error", wasmmod.I32Const(buf)).expect(0, `{"step":2}`)
		return g.answerBuffer(buf)
	},
	"workflow-domain-refused": func() []byte {
		g := newGuest()
		g.call("cs_cadence_describe_workflow", g.text(`{"domain":"billing","workflowId":"order-7"}`), wasmmod.I32Const(buf)).expect(-2, `{"step":1}`)
		g.call("cs_last_error", wasmmod.I32Const(buf)).expect(0, `{"step":2}`)
		return g.answerBuffer(buf)
	},
	"workflow-unreachable": func() []byte {
		g := newGuest()
		g.call("cs_cadence_describe_workflow", g.text(`{"domain":"orders","workflowId":"order-7"}`), wasmmod.I32Const(buf)).expect(-3, `{"step":1}`)
		g.call("cs_last_error", wasmmod.I32Const(buf)).expect(0, `{"step":2}`)
		return g.answerBuffer(buf)
	},
	"capability-denied": func() []byte {
		g := newGuest()
		g.call("cs_kv_get2", g.text("forbidden:key"), wasmmod.I32Const(buf)).drop()
		g.call("cs_fail_last")
		return g.answer(`{"statusCode":200,"body":"ok"}`)
	},
	"timeout": func() []byte {
		g := newGuest()
		g.body = append(g.body, 0x03, 0x40, 0x0c, 0x00, 0x0b) // loop; br 0; end
		return g.answerNothing()
	},
}

// Where a guest keeps what the host answers: a cs_buf, and the sum of
// cs_kv_incr. Its text lies below them, and cs_alloc hands out room above.
const (
	buf     int32 = 1024
	sum     int32 = 1040
	textEnd int32 = buf
)

// abi are the imports a guest may call, with their types, as
// spec/wasm/cs_host.h declares them.
var abi = func() map[string]wasmmod.Import {
	i32, i64 := wasmmod.I32, wasmmod.I64
	status := []wasmmod.ValueType{i32}
	out := map[string]wasmmod.Import{
		"cs_log_write":         {Params: []wasmmod.ValueType{i32, i32, i32}, Results: status},
		"cs_kv_get2":           {Params: []wasmmod.ValueType{i32, i32, i32}, Results: status},
		"cs_kv_incr":           {Params: []wasmmod.ValueType{i32, i32, i64, i32, i32}, Results: status},
		"cs_kv_set_if":         {Params: []wasmmod.ValueType{i32, i32, i32, i32, i32, i32, i32, i32}, Results: status},
		"cs_env_get":           {Params: []wasmmod.ValueType{i32, i32, i32}, Results: status},
		"cs_env_list":          {Params: []wasmmod.ValueType{i32}, Results: status},
		"cs_last_error":        {Params: []wasmmod.ValueType{i32}, Results: status},
		"cs_fail":              {Params: []wasmmod.ValueType{i32, i32}},
		"cs_fail_last":         {},
		"cs_cadence_heartbeat": {Params: []wasmmod.ValueType{i32, i32}, Results: status},

		"cs_cadence_describe_workflow": {Params: []wasmmod.ValueType{i32, i32, i32}, Results: status},
	}
	for name, imp := range out {
		imp.Name = name
		out[name] = imp
	}
	return out
}()

// guest assembles the module of a fixture: the body of handle, the imports
// it calls and the text it passes them.
type guest struct {
	imports []wasmmod.Import
	data    []byte
	body    []byte
}

func newGuest() *guest {
	// Text starts past 0, which a host may read as no address.
	return &guest{data: make([]byte, 16)}
}

// text places s in the memory of the module and is the instructions that
// push where it is and its length.
func (g *guest) text(s string) []byte {
	ptr := int32(len(g.data))
	g.data = append(g.data, s...)
	if int32(len(g.data)) > textEnd {
		panic("the text of the guest runs into its buffers")
	}
	return append(wasmmod.I32Const(ptr), wasmmod.I32Const(int32(len(s)))...)
}

// load is the instructions that push the i32 at addr: i32.load.
func (g *guest) load(addr int32) []byte {
	return append(wasmmod.I32Const(addr), 0x28, 0x02, 0x00)
}

// call calls the import name with args, instructions that push its
// arguments, leaving what it returns on the stack.
func (g *guest) call(name string, args ...[]byte) *guest {
	i := slices.IndexFunc(g.imports, func(imp wasmmod.Import) bool { return imp.Name == name })
	if i < 0 {
		imp, ok := abi[name]
		if !ok {
			panic("no import " + name)
		}
		g.imports = append(g.imports, imp)
		i = len(g.imports) - 1
	}
	for _, arg := range args {
		g.body = append(g.body, arg...)
	}
	g.body = append(g.body, wasmmod.Call(i)...)
	return g
}

// drop drops what the last call returned.
func (g *guest) drop() { g.body = append(g.body, 0x1a) }

// expect goes on when the last call returned status, and otherwise answers
// otherwise, which says where the function went another way.
func (g *guest) expect(status int32, otherwise string) {
	g.body = append(g.body, wasmmod.I32Const(status)...)
	g.body = append(g.body, 0x47, 0x04, 0x40) // i32.ne; if
	g.body = append(g.body, g.packed(otherwise)...)
	g.body = append(g.body, 0x0f, 0x0b) // return; end
}

// packed is the instruction that pushes text, placed in memory, packed as
// handle answers it.
func (g *guest) packed(text string) []byte {
	ptr := int32(len(g.data))
	g.text(text)
	return wasmmod.Answer(uint32(ptr), uint32(len(text)))
}

// answer ends handle with text as its answer, and builds the module.
func (g *guest) answer(text string) []byte {
	g.body = append(g.body, g.packed(text)...)
	return g.build()
}

// answerNothing ends handle with no answer, an empty 200.
func (g *guest) answerNothing() []byte {
	g.body = append(g.body, wasmmod.ReturnEmpty...)
	return g.build()
}

// answerBuffer ends handle with the bytes of the cs_buf at addr.
func (g *guest) answerBuffer(addr int32) []byte {
	g.body = append(g.body, wasmmod.I32Const(addr)...)
	g.body = append(g.body, 0x35, 0x02, 0x00) // i64.load32_u: the address
	g.body = append(g.body, wasmmod.I64Const(32)...)
	g.body = append(g.body, 0x86) // i64.shl
	g.body = append(g.body, wasmmod.I32Const(addr)...)
	g.body = append(g.body, 0x35, 0x02, 0x04) // i64.load32_u offset=4: the length
	g.body = append(g.body, 0x84)             // i64.or
	return g.build()
}

func (g *guest) build() []byte {
	return wasmmod.Module{MinPages: 1, Imports: g.imports, Data: g.data, Handle: g.body}.Build()
}

func TestAGuestPlacesItsText(t *testing.T) {
	g := newGuest()
	g.call("cs_log_write", wasmmod.I32Const(0), g.text("hi")).drop()
	module := g.answer("ok")
	if !bytes.Contains(module, []byte("cs_log_write")) || !strings.Contains(string(g.data), "hiok") {
		t.Fatalf("data %q", g.data)
	}
}
