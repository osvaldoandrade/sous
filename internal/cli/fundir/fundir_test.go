package fundir

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
)

func write(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRead(t *testing.T) {
	tests := []struct {
		name      string
		files     map[string]string
		wantPaths []string
		wantErr   string
	}{
		{
			"cs-js",
			map[string]string{"manifest.json": `{"runtime":"cs-js"}`, "function.js": "x", "README.md": "not sent"},
			[]string{"function.js", "manifest.json"},
			"",
		},
		{"no runtime is cs-js", map[string]string{"manifest.json": `{}`, "function.js": "x"}, []string{"function.js", "manifest.json"}, ""},
		{"cs-python", map[string]string{"manifest.json": `{"runtime":"cs-python"}`, "function.py": "x"}, []string{"function.py", "manifest.json"}, ""},
		{"cs-wasm", map[string]string{"manifest.json": `{"runtime":"cs-wasm"}`, "module.wasm": "x"}, []string{"manifest.json", "module.wasm"}, ""},
		{
			"imports by path",
			map[string]string{"manifest.json": `{"imports":{"lib":{"path":"lib/util.js"},"remote":{"url":"https://x"}}}`, "function.js": "x", "lib/util.js": "u"},
			[]string{"function.js", "lib/util.js", "manifest.json"},
			"",
		},
		{"no manifest", map[string]string{"function.js": "x"}, nil, "no manifest.json in"},
		{"a manifest that is not JSON", map[string]string{"manifest.json": "{"}, nil, "manifest.json is not valid JSON"},
		{"an unknown runtime", map[string]string{"manifest.json": `{"runtime":"cs-ruby"}`}, nil, `unknown runtime "cs-ruby"`},
		{"no entry file", map[string]string{"manifest.json": `{"runtime":"cs-python"}`}, nil, "no function.py in"},
		{"a missing import", map[string]string{"manifest.json": `{"imports":{"lib":{"path":"lib.js"}}}`, "function.js": "x"}, nil, "could not read lib.js"},
		{"an import outside the directory", map[string]string{"manifest.json": `{"imports":{"lib":{"path":"../secret.js"}}}`, "function.js": "x"}, nil, "could not read ../secret.js"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := t.TempDir()
			write(t, base, map[string]string{"secret.js": "outside"})
			dir := filepath.Join(base, "fn")
			if err := os.Mkdir(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			write(t, dir, tt.files)
			f, err := Read(dir)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got %v, want an error with %q", err, tt.wantErr)
				}
				if failure.ExitCode(err) != failure.ExitUsage {
					t.Fatalf("exit %d", failure.ExitCode(err))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := f.Paths(); !reflect.DeepEqual(got, tt.wantPaths) {
				t.Fatalf("paths %v, want %v", got, tt.wantPaths)
			}
			if string(f.Files["manifest.json"]) != tt.files["manifest.json"] {
				t.Fatal("the manifest is not sent as it is")
			}
		})
	}
	if _, err := Read(filepath.Join(t.TempDir(), "missing")); err == nil || !strings.Contains(err.Error(), "could not open the directory") {
		t.Fatalf("a missing directory: %v", err)
	}
}

func TestTheHintOfAMissingModule(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{"manifest.json": `{"runtime":"cs-wasm"}`})
	_, err := Read(dir)
	if e := failure.Of(err); !strings.Contains(e.Hint, "build module.wasm") {
		t.Fatalf("hint %q", e.Hint)
	}
}
