package templates

import (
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
		{domain.RuntimeCSPython, "cs_python.pyi", types.Python},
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
