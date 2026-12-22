package types

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

var update = flag.Bool("update", false, "write the declarations the packages for function authors ship")

// The packages for function authors ship the declarations of this package:
// the npm package @osvaldoandrade/sous-function cs.d.ts as its index.d.ts,
// and the PyPI distribution sous-function cs_python.pyi as the stubs of the
// module cs. go test ./internal/runtime/types -run TestThePackagesShipTheDeclarations -update
// writes them.
func TestThePackagesShipTheDeclarations(t *testing.T) {
	for _, tc := range []struct {
		path   string
		source []byte
	}{
		{"../../../sdk/function/typescript/index.d.ts", JavaScript},
		{"../../../sdk/function/python/cs-stubs/__init__.pyi", Python},
	} {
		if *update {
			if err := os.WriteFile(tc.path, tc.source, 0o644); err != nil { //nolint:gosec // G306: source code of the repository
				t.Fatal(err)
			}
		}
		got, err := os.ReadFile(tc.path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, tc.source) {
			t.Errorf("%s is not the declarations of the runtime: run go test ./internal/runtime/types -run TestThePackagesShipTheDeclarations -update", tc.path)
		}
	}
}

// The npm package is the declarations alone: its types are index.d.ts, and
// it ships nothing that runs.
func TestTheNpmPackageIsTypesOnly(t *testing.T) {
	raw, err := os.ReadFile("../../../sdk/function/typescript/package.json")
	if err != nil {
		t.Fatal(err)
	}
	var pkg struct {
		Name         string            `json:"name"`
		Types        string            `json:"types"`
		Main         string            `json:"main"`
		Files        []string          `json:"files"`
		Dependencies map[string]string `json:"dependencies"`
	}
	if err := json.Unmarshal(raw, &pkg); err != nil {
		t.Fatal(err)
	}
	if pkg.Name != "@osvaldoandrade/sous-function" || pkg.Types != "./index.d.ts" || pkg.Main != "" || len(pkg.Dependencies) > 0 {
		t.Errorf("package.json: %+v", pkg)
	}
	if !slices.Equal(pkg.Files, []string{"index.d.ts", "README.md", "LICENSE"}) {
		t.Errorf("the package ships %v", pkg.Files)
	}
}

// The distribution's metadata names it sous-function and ships the stubs
// and their marker, and the stubs are Python. The check needs python3 3.11
// or newer, for tomllib; the wheel is built by the release.
func TestThePyPIDistributionShipsTheStubs(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed")
	}
	dir, err := filepath.Abs("../../../sdk/function/python")
	if err != nil {
		t.Fatal(err)
	}
	const check = `
import ast, json, sys, tomllib
dir = sys.argv[1]
with open(dir + "/pyproject.toml", "rb") as f:
    meta = tomllib.load(f)
with open(dir + "/cs-stubs/__init__.pyi") as f:
    ast.parse(f.read())
print(json.dumps({
    "name": meta["project"]["name"],
    "packages": meta["tool"]["setuptools"]["packages"],
    "data": meta["tool"]["setuptools"]["package-data"],
    "classifiers": meta["project"]["classifiers"],
    "readme": meta["project"]["readme"],
}))
`
	out, err := exec.CommandContext(t.Context(), python, "-I", "-c", check, dir).Output() //nolint:gosec // G204: python3 of the PATH, as the runtime runs it
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatal(err)
		}
		if bytes.Contains(exit.Stderr, []byte("No module named 'tomllib'")) {
			t.Skip("python3 has no tomllib")
		}
		t.Fatalf("%v: %s", err, exit.Stderr)
	}
	var got struct {
		Name        string              `json:"name"`
		Packages    []string            `json:"packages"`
		Data        map[string][]string `json:"data"`
		Classifiers []string            `json:"classifiers"`
		Readme      string              `json:"readme"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "sous-function" || !slices.Equal(got.Packages, []string{"cs-stubs"}) || !slices.Contains(got.Classifiers, "Typing :: Stubs Only") {
		t.Errorf("pyproject.toml: %+v", got)
	}
	if !slices.Equal(got.Data["cs-stubs"], []string{"__init__.pyi", "py.typed"}) {
		t.Errorf("the distribution ships %v", got.Data)
	}
	for _, file := range append(got.Data["cs-stubs"], "../"+got.Readme) {
		if _, err := os.Stat(filepath.Join(dir, "cs-stubs", file)); err != nil {
			t.Error(err)
		}
	}
}
