package types

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"slices"
	"testing"
)

var update = flag.Bool("update", false, "write the declarations the packages for function authors ship")

// The packages for function authors ship the declarations of this package:
// the npm package @osvaldoandrade/sous-function cs.d.ts as its index.d.ts.
// go test ./internal/runtime/types -run TestThePackagesShipTheDeclarations -update
// writes them.
func TestThePackagesShipTheDeclarations(t *testing.T) {
	for _, tc := range []struct {
		path   string
		source []byte
	}{
		{"../../../sdk/function/typescript/index.d.ts", JavaScript},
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
