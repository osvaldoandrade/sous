package wasm

import (
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// headerPath is the C header of the ABI.
const headerPath = "../../../spec/wasm/cs_host.h"

var (
	// cDeclaration matches an import or an export the header declares:
	// CS_IMPORT(name) type name(params);
	cDeclaration = regexp.MustCompile(`CS_(IMPORT|EXPORT)\((\w+)\)\s*(?:CS_NORETURN\s+)?([\w ]+?\s*\**)\s*(\w+)\s*\(([^)]*)\)\s*;`)
	// cConstant matches a constant the header defines: #define CS_NAME 1.
	cConstant = regexp.MustCompile(`(?m)^#define\s+(CS_\w+)\s+\(?(-?\d+)\)?`)
)

// signature is the type of a function of WebAssembly.
type signature struct {
	params, results []api.ValueType
}

func (s signature) String() string {
	name := func(types []api.ValueType) string {
		var out []string
		for _, t := range types {
			out = append(out, api.ValueTypeName(t))
		}
		return "(" + strings.Join(out, ", ") + ")"
	}
	return name(s.params) + " -> " + name(s.results)
}

func (s signature) equal(o signature) bool {
	return slices.Equal(s.params, o.params) && slices.Equal(s.results, o.results)
}

// valueType is the WebAssembly type a C type of the header lowers to on
// wasm32, or false for void.
func valueType(t *testing.T, c string) (api.ValueType, bool) {
	t.Helper()
	if strings.Contains(c, "*") {
		return api.ValueTypeI32, true
	}
	switch strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(c), "const ")) {
	case "int32_t", "uint32_t":
		return api.ValueTypeI32, true
	case "int64_t", "uint64_t":
		return api.ValueTypeI64, true
	case "void", "":
		return 0, false
	}
	t.Fatalf("the header uses the type %q, which the test does not lower", c)
	return 0, false
}

// cDeclarations reads the imports and the exports the header declares, with
// the types they lower to.
func cDeclarations(t *testing.T, header string) (imports, exports map[string]signature) {
	t.Helper()
	imports, exports = map[string]signature{}, map[string]signature{}
	for _, m := range cDeclaration.FindAllStringSubmatch(header, -1) {
		kind, name, result, function, params := m[1], m[2], m[3], m[4], m[5]
		if name != function {
			t.Errorf("CS_%s(%s) declares %s", kind, name, function)
		}
		var sig signature
		if vt, ok := valueType(t, result); ok {
			sig.results = []api.ValueType{vt}
		}
		for _, param := range strings.Split(params, ",") {
			param = strings.TrimSpace(param)
			if param == "void" || param == "" {
				continue
			}
			typ := strings.TrimSpace(param[:strings.LastIndexAny(param, " *")+1])
			if vt, ok := valueType(t, typ); ok {
				sig.params = append(sig.params, vt)
			}
		}
		if kind == "IMPORT" {
			imports[name] = sig
		} else {
			exports[name] = sig
		}
	}
	return imports, exports
}

// The header declares every import of the host module, with the type the
// host gives it, and nothing else; the exports the runtime calls, with the
// types it calls them with; and the constants of the ABI with their values.
func TestTheCHeaderIsTheABI(t *testing.T) {
	raw, err := os.ReadFile(headerPath)
	if err != nil {
		t.Fatal(err)
	}
	header := string(raw)
	imports, exports := cDeclarations(t, header)

	ctx := t.Context()
	runtime := wazero.NewRuntime(ctx)
	defer func() { _ = runtime.Close(ctx) }()
	if err := registerHostModule(ctx, runtime, &hostBridge{}); err != nil {
		t.Fatal(err)
	}
	host := runtime.Module(hostName).ExportedFunctionDefinitions()
	if got, want := slices.Sorted(maps.Keys(imports)), slices.Sorted(slices.Values(Imports())); !slices.Equal(got, want) {
		t.Errorf("the header declares the imports %v, the runtime allows %v", got, want)
	}
	for name, sig := range imports {
		def, ok := host[name]
		if !ok {
			continue
		}
		if want := (signature{def.ParamTypes(), def.ResultTypes()}); !sig.equal(want) {
			t.Errorf("%s: the header declares %s, the host %s", name, sig, want)
		}
	}

	// What module.go calls: cs_alloc(size) for room, cs_free(ptr, size)
	// once it read the response, handle(ptr, len) for the response.
	i32, i64 := api.ValueTypeI32, api.ValueTypeI64
	called := map[string]signature{
		"cs_alloc": {[]api.ValueType{i32}, []api.ValueType{i32}},
		"cs_free":  {[]api.ValueType{i32, i32}, nil},
		"handle":   {[]api.ValueType{i32, i32}, []api.ValueType{i64}},
	}
	if got, want := slices.Sorted(maps.Keys(exports)), slices.Sorted(maps.Keys(called)); !slices.Equal(got, want) {
		t.Errorf("the header declares the exports %v, the runtime calls %v", got, want)
	}
	for name, sig := range exports {
		if want, ok := called[name]; ok && !sig.equal(want) {
			t.Errorf("%s: the header declares %s, the runtime calls %s", name, sig, want)
		}
	}

	defined := map[string]int32{}
	for _, m := range cConstant.FindAllStringSubmatch(header, -1) {
		v, err := strconv.ParseInt(m[2], 10, 32)
		if err != nil {
			t.Fatal(err)
		}
		defined[m[1]] = int32(v)
	}
	want := Statuses()
	maps.Copy(want, namedConstants())
	if !maps.Equal(defined, want) {
		t.Errorf("the header defines %v, the ABI has %v", defined, want)
	}
}

// cBlock matches a block of C code in a page of the wiki.
var cBlock = regexp.MustCompile("(?s)```c\n(.*?)```")

// The function in C of the page on WebAssembly functions, written against
// the header, compiles, as C and as C++, with every warning an error. The
// test needs a C compiler; the host's is enough, since no code is
// generated.
func TestACGuestCompilesAgainstTheHeader(t *testing.T) {
	include, err := filepath.Abs(filepath.Dir(headerPath))
	if err != nil {
		t.Fatal(err)
	}
	page, err := os.ReadFile("../../../wiki/Creating-Functions-WebAssembly.md")
	if err != nil {
		t.Fatal(err)
	}
	var guests []string
	for _, m := range cBlock.FindAllStringSubmatch(string(page), -1) {
		if strings.Contains(m[1], `#include "cs_host.h"`) {
			guests = append(guests, m[1])
		}
	}
	if len(guests) == 0 {
		t.Fatal("the page on WebAssembly functions has no function in C")
	}
	for i, guest := range guests {
		source := filepath.Join(t.TempDir(), "guest"+strconv.Itoa(i)+".c")
		if err := os.WriteFile(source, []byte(guest), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, compile := range [][]string{
			{"cc", "-std=c11", "-Wpedantic"},
			{"c++", "-std=c++11", "-x", "c++"},
		} {
			if _, err := exec.LookPath(compile[0]); err != nil {
				t.Logf("no %s: %v", compile[0], err)
				continue
			}
			args := slices.Concat(compile[1:], []string{"-fsyntax-only", "-Wall", "-Wextra", "-Werror", "-I", include, source})
			if out, err := exec.CommandContext(t.Context(), compile[0], args...).CombinedOutput(); err != nil {
				t.Errorf("%s %s: %v\n%s", compile[0], strings.Join(args, " "), err, out)
			}
		}
	}
}
