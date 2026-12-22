package wasm

import (
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/tetratelabs/wazero/api"
)

// The crates for functions in Rust, which declare the ABI of the header in
// Rust: the imports and the constants in abi/mod.rs, their stand-ins on
// other targets in abi/host.rs, and the export handle in the macro.
const (
	rustABIPath   = "../../../sdk/function/rust/sous-function/src/abi/mod.rs"
	rustHostPath  = "../../../sdk/function/rust/sous-function/src/abi/host.rs"
	rustMacroPath = "../../../sdk/function/rust/sous-function-macros/src/lib.rs"
)

var (
	// rustFunction matches a function a Rust file declares, with or
	// without a body: fn name(params) -> result.
	rustFunction = regexp.MustCompile(`fn\s+(\w+)\s*\(([^)]*)\)\s*(?:->\s*([^;{]+?))?\s*[;{]`)
	// rustConstant matches a constant of the ABI: const CS_NAME: i32 = 1;
	rustConstant = regexp.MustCompile(`(?m)^\s*pub\(crate\) const (CS_\w+): i32 = (-?\d+);`)
)

// rustFunctions reads the functions of source, by name: the type of each
// parameter and of the result, "" for none, as Rust writes them. A name
// declared again later, as in a test, keeps its first declaration.
func rustFunctions(source string) map[string][]string {
	out := map[string][]string{}
	for _, m := range rustFunction.FindAllStringSubmatch(source, -1) {
		if _, seen := out[m[1]]; seen {
			continue
		}
		var types []string
		for _, param := range strings.Split(m[2], ",") {
			if _, typ, ok := strings.Cut(param, ":"); ok {
				types = append(types, strings.Join(strings.Fields(typ), " "))
			}
		}
		out[m[1]] = append(types, strings.TrimSpace(m[3]))
	}
	return out
}

// rustValueType is the WebAssembly type a Rust type of the ABI lowers to on
// wasm32, or false for none.
func rustValueType(t *testing.T, typ string) (api.ValueType, bool) {
	t.Helper()
	switch {
	case strings.HasPrefix(typ, "*const ") || strings.HasPrefix(typ, "*mut "):
		return api.ValueTypeI32, true
	case typ == "i32" || typ == "u32":
		return api.ValueTypeI32, true
	case typ == "i64" || typ == "u64":
		return api.ValueTypeI64, true
	case typ == "" || typ == "!":
		return 0, false
	}
	t.Fatalf("the crate uses the type %q, which the test does not lower", typ)
	return 0, false
}

// rustSignature lowers the types of a function rustFunctions read.
func rustSignature(t *testing.T, types []string) signature {
	t.Helper()
	var sig signature
	for _, typ := range types[:len(types)-1] {
		if vt, ok := rustValueType(t, typ); ok {
			sig.params = append(sig.params, vt)
		}
	}
	if vt, ok := rustValueType(t, types[len(types)-1]); ok {
		sig.results = []api.ValueType{vt}
	}
	return sig
}

func readSource(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// The crate sous-function imports from env the functions of the header with
// the types the header gives them: every import but those of the first ABI,
// whose forms with a status it imports instead. Where no host runs the
// module, it calls stand-ins of the same signatures. It exports cs_alloc,
// cs_free and, through #[handler], handle as the header declares them, and
// has the constants of the header.
func TestTheRustCrateDeclaresTheHeader(t *testing.T) {
	header := readSource(t, headerPath)
	imports, exports := cDeclarations(t, header)
	abi := readSource(t, rustABIPath)

	start := strings.Index(abi, "#[link(wasm_import_module = \"env\")]\n    unsafe extern \"C\" {")
	if start < 0 || !strings.Contains(abi[:start], "#[cfg(target_arch = \"wasm32\")]\nmod imports {") {
		t.Fatalf("%s has no extern block of env for wasm32", rustABIPath)
	}
	block, _, ok := strings.Cut(abi[start:], "\n    }\n")
	if !ok {
		t.Fatalf("%s: the extern block of env does not end", rustABIPath)
	}
	declared := rustFunctions(block)

	firstABI := []string{"cs_http_fetch", "cs_kv_get"}
	if got, want := slices.Sorted(maps.Keys(declared)), slices.DeleteFunc(slices.Sorted(maps.Keys(imports)), func(name string) bool {
		return slices.Contains(firstABI, name)
	}); !slices.Equal(got, want) {
		t.Errorf("the crate imports %v, the header declares %v besides the first ABI", got, want)
	}
	for name, types := range declared {
		if want, ok := imports[name]; ok && !rustSignature(t, types).equal(want) {
			t.Errorf("%s: the crate imports %s, the header declares %s", name, rustSignature(t, types), want)
		}
	}

	// The stand-ins take and answer what the imports do, as Rust writes
	// it, so that the code over them is the code that runs in cs-wasm.
	standIns := rustFunctions(readSource(t, rustHostPath))
	for name, types := range declared {
		if got := standIns[name]; !slices.Equal(got, types) {
			t.Errorf("%s: the stand-in is %v, the import %v", name, got, types)
		}
	}

	functions := rustFunctions(abi)
	macro := readSource(t, rustMacroPath)
	if !strings.Contains(macro, `unsafe(export_name = "handle")`) {
		t.Errorf("%s does not export handle", rustMacroPath)
	}
	functions["handle"] = rustFunctions(macro)["__sous_function_handle"]
	for name, want := range exports {
		types, ok := functions[name]
		if !ok {
			t.Errorf("the crate does not export %s", name)
			continue
		}
		if got := rustSignature(t, types); !got.equal(want) {
			t.Errorf("%s: the crate exports %s, the header declares %s", name, got, want)
		}
	}
	for _, name := range []string{"cs_alloc", "cs_free"} {
		if !strings.Contains(abi, "#[cfg_attr(target_arch = \"wasm32\", unsafe(no_mangle))]\npub "+map[string]string{"cs_alloc": "extern", "cs_free": "unsafe extern"}[name]+" \"C\" fn "+name+"(") {
			t.Errorf("the crate does not export %s on wasm32", name)
		}
	}

	if !strings.Contains(abi, "#[repr(C)]\npub(crate) struct CsBuf {\n    pub(crate) ptr: *mut u8,\n    pub(crate) len: usize,\n}") {
		t.Errorf("the crate's CsBuf is not two words, two little-endian u32 on wasm32")
	}

	constants := map[string]int32{}
	for _, m := range rustConstant.FindAllStringSubmatch(abi, -1) {
		v, err := strconv.ParseInt(m[2], 10, 32)
		if err != nil {
			t.Fatal(err)
		}
		constants[m[1]] = int32(v)
	}
	want := Statuses()
	maps.Copy(want, namedConstants())
	if !maps.Equal(constants, want) {
		t.Errorf("the crate defines %v, the header %v", constants, want)
	}
}

func TestRustFunctions(t *testing.T) {
	got := rustFunctions("pub(crate) fn a(x: *const u8,\n  n: u32) -> i32;\nfn b(out: *mut CsBuf) -> !;\npub extern \"C\" fn c() {\n}")
	want := map[string][]string{"a": {"*const u8", "u32", "i32"}, "b": {"*mut CsBuf", "!"}, "c": {""}}
	if !maps.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("got %v", got)
	}
}
