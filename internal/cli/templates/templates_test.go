package templates

import (
	"bytes"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime/types"
)

func TestEveryRuntimeHasTheDefaultTemplate(t *testing.T) {
	if got, want := Runtimes(), domain.SupportedManifestRuntimes; !reflect.DeepEqual(got, []string{"cs-js", "cs-python", "cs-wasm"}) || len(got) != len(want) {
		t.Fatalf("runtimes %v, the manifest knows %v", got, want)
	}
	for _, rt := range Runtimes() {
		if !Exists(rt, Default) {
			t.Errorf("%s has no %s template", rt, Default)
		}
	}
	if got := Names(domain.RuntimeCSJS); !reflect.DeepEqual(got, []string{"cadence-activity", "codeq-consumer", "http-handler", "scheduled-job"}) {
		t.Errorf("cs-js templates %v", got)
	}
	if Exists(domain.RuntimeCSJS, "nope") || Exists("cs-ruby", Default) || Names("cs-ruby") != nil {
		t.Error("a template that does not exist exists")
	}
}

// Every template is a function of its runtime: a valid manifest that names
// the runtime and its entry file, the entry file when it is source code, a
// description, and the declarations of the runtime.
func TestEveryTemplate(t *testing.T) {
	for _, rt := range Runtimes() {
		for _, name := range Names(rt) {
			t.Run(rt+"/"+name, func(t *testing.T) {
				if Description(rt, name) == "" {
					t.Error("no description")
				}
				files, err := Render(rt, name, Variables{Name: "fn_1"})
				if err != nil {
					t.Fatal(err)
				}
				for file, data := range files {
					if strings.Contains(string(data), "{{.Name}}") {
						t.Errorf("%s keeps the placeholder", file)
					}
				}
				m, err := domain.ParseManifest(files["manifest.json"])
				if err != nil {
					t.Fatalf("manifest: %v", err)
				}
				if !strings.Contains(string(files["manifest.json"]), `"name": "fn_1"`) || m.Runtime != rt || m.Entry != bundle.EntryFile(rt) {
					t.Errorf("manifest %+v", m)
				}
				_, hasEntry := files[m.Entry]
				if wantEntry := rt != domain.RuntimeCSWASM; hasEntry != wantEntry {
					t.Errorf("entry file %s written: %v", m.Entry, hasEntry)
				}
				file, decl := Types(rt)
				if file != "" && string(files[file]) != string(decl) {
					t.Errorf("%s is not the declarations of %s", file, rt)
				}
			})
		}
	}
}

func TestTypes(t *testing.T) {
	tests := []struct {
		runtime, file string
		want          []byte
	}{
		{domain.RuntimeCSJS, "cs.d.ts", types.JavaScript},
		{domain.RuntimeCSPython, "cs.pyi", types.Python},
		{domain.RuntimeCSWASM, "", nil},
	}
	for _, tt := range tests {
		file, decl := Types(tt.runtime)
		if file != tt.file || string(decl) != string(tt.want) {
			t.Errorf("%s: %s", tt.runtime, file)
		}
	}
	// The declarations returned are a copy.
	_, decl := Types(domain.RuntimeCSJS)
	decl[0] = '#'
	if types.JavaScript[0] == '#' {
		t.Fatal("Types returned the embedded declarations themselves")
	}
}

func TestRenderRefusesAnUnknownTemplate(t *testing.T) {
	_, err := Render(domain.RuntimeCSPython, "scheduled-job", Variables{})
	if err == nil || !strings.Contains(err.Error(), `unknown template "scheduled-job" of cs-python (available: http-handler)`) {
		t.Fatalf("got %v", err)
	}
}

func TestSDKVersion(t *testing.T) {
	for _, tc := range []struct{ cli, want string }{
		{"v0.4.0", "0.4.0"},
		{"v1.2.3-rc.1", "1.2.3-rc.1"},
		{"devel", "*"},
		{"", "*"},
		{"v0.3.1-0.20261222103000-0123456789ab", "*"},
		{"0.4.0", "*"},
	} {
		if got := SDKVersion(tc.cli); got != tc.want {
			t.Errorf("SDKVersion(%q) = %q, want %q", tc.cli, got, tc.want)
		}
	}
}

// The function in Rust of cs-wasm is the example of the crate sous-function,
// which cargo test builds against the crate, and depends on the crate of
// the release of the CLI.
func TestTheRustTemplateIsTheExampleOfTheCrate(t *testing.T) {
	example, err := os.ReadFile("../../../sdk/function/rust/sous-function/examples/http_handler.rs")
	if err != nil {
		t.Fatal(err)
	}
	source, err := embedded.ReadFile(root + "/cs-wasm/http-handler/src/lib.rs")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(source, example) {
		t.Error("src/lib.rs of the cs-wasm template is not examples/http_handler.rs of sous-function: copy one onto the other")
	}

	files, err := Render(domain.RuntimeCSWASM, Default, Variables{Name: "fn_1", SDKVersion: "0.4.0"})
	if err != nil {
		t.Fatal(err)
	}
	cargo := string(files["Cargo.toml"])
	for _, want := range []string{`name = "fn_1"`, `name = "module"`, `crate-type = ["cdylib"]`, `sous-function = "0.4.0"`} {
		if !strings.Contains(cargo, want) {
			t.Errorf("Cargo.toml has no %s:\n%s", want, cargo)
		}
	}
	if !strings.Contains(string(files["src/lib.rs"]), `const NAME: &str = "fn_1";`) {
		t.Error("src/lib.rs does not name the function")
	}
	if files, _ := Render(domain.RuntimeCSWASM, Default, Variables{Name: "fn_1"}); !strings.Contains(string(files["Cargo.toml"]), `sous-function = "*"`) {
		t.Error("without a version, the function does not take any version of the crate")
	}
}

// The templates of cs-js and cs-python name the package that ships the
// declarations they write.
func TestTheTemplatesNameThePackagesOfTheirTypes(t *testing.T) {
	packages := map[string]string{
		domain.RuntimeCSJS:     "@osvaldoandrade/sous-function",
		domain.RuntimeCSPython: "pip install sous-function",
		domain.RuntimeCSWASM:   "sous-function",
	}
	for _, rt := range Runtimes() {
		for _, name := range Names(rt) {
			files, err := Render(rt, name, Variables{Name: "fn_1"})
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(files["README.md"]), packages[rt]) {
				t.Errorf("%s/%s: README.md does not name %s", rt, name, packages[rt])
			}
		}
	}
}
