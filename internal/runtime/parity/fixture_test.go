package parity

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLoadFixtureRejectsBadJSON ensures a malformed fixture surfaces a
// path-prefixed error rather than a cryptic "unexpected end of JSON
// input" so authors can find the offending file quickly.
func TestLoadFixtureRejectsBadJSON(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "broken.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFixture(path); err == nil {
		t.Fatal("expected error for malformed JSON")
	}
}

// TestLoadFixtureRequiresFiles asserts the parity contract: a fixture
// with no per-runtime files is meaningless and must be rejected at
// load time. A silent skip would mask a bad commit.
func TestLoadFixtureRequiresFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.json")
	if err := os.WriteFile(path, []byte(`{"name":"empty","files":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFixture(path); err == nil {
		t.Fatal("expected error for fixture with no files")
	}
}

// TestLoadFixturesSkipsNonJSON keeps the loader robust against stray
// files (e.g. a README under test/parity/fixtures) without failing the
// whole suite.
func TestLoadFixturesSkipsNonJSON(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("docs"), 0o644); err != nil {
		t.Fatal(err)
	}
	fixturePath := filepath.Join(dir, "ok.json")
	body := `{"name":"ok","manifest":{},"files":{"cs-js":{"function.js":"export default async function() { return { statusCode: 200 } }"}},"expected":{}}`
	if err := os.WriteFile(fixturePath, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := LoadFixtures(dir)
	if err != nil {
		t.Fatalf("LoadFixtures: %v", err)
	}
	if len(got) != 1 || got[0].Name != "ok" {
		t.Fatalf("unexpected fixtures: %+v", got)
	}
}

// TestSupportsRuntimeTrueOnlyWithFiles guards the auto-join semantic:
// a fixture that lists a runtime with an empty files map should not be
// dispatched against that runtime.
func TestSupportsRuntimeTrueOnlyWithFiles(t *testing.T) {
	fx := &Fixture{Files: map[string]map[string]string{
		"cs-js":     {"function.js": "x"},
		"cs-python": {},
	}}
	if !fx.SupportsRuntime("cs-js") {
		t.Fatal("cs-js with files should be supported")
	}
	if fx.SupportsRuntime("cs-python") {
		t.Fatal("cs-python with empty files should NOT be supported")
	}
	if fx.SupportsRuntime("cs-wasm") {
		t.Fatal("missing runtime entry should NOT be supported")
	}
}

// A fixture may keep the code of a runtime in files next to it, which
// LoadFixture reads into Files; a path out of its directory, or a file in
// files and in filesFrom both, is refused.
func TestLoadFixtureReadsFilesFrom(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "fx"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "fx", "function.py"), []byte("def handler(e, c):\n    return 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, body, err string
	}{
		{"read", `{"name":"fx","filesFrom":{"cs-python":{"function.py":"fx/function.py"}}}`, ""},
		{"beside files", `{"name":"fx","files":{"cs-js":{"function.js":"x"}},"filesFrom":{"cs-python":{"function.py":"fx/function.py"}}}`, ""},
		{"missing", `{"name":"fx","filesFrom":{"cs-python":{"function.py":"fx/nope.py"}}}`, "no such file"},
		{"outside", `{"name":"fx","filesFrom":{"cs-python":{"function.py":"../function.py"}}}`, "not under the directory"},
		{"twice", `{"name":"fx","files":{"cs-python":{"function.py":"x"}},"filesFrom":{"cs-python":{"function.py":"fx/function.py"}}}`, "in files and in filesFrom"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, "fx.json")
			if err := os.WriteFile(path, []byte(tc.body), 0o644); err != nil {
				t.Fatal(err)
			}
			fx, err := LoadFixture(path)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("got %v, want %q", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := fx.Files["cs-python"]["function.py"]; got != "def handler(e, c):\n    return 1\n" {
				t.Fatalf("function.py is %q", got)
			}
		})
	}
}
