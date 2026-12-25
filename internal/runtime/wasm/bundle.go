package wasm

import (
	"github.com/osvaldoandrade/sous/internal/domain"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// reading is what the runner reads from a bundle (rt.ReadBundle): its
// manifest and its module, or why its function cannot run. It is read from
// the bytes alone, and nothing changes it: the invocations of the bundle
// share it, and the module compiled from it keeps the bytes of the module.
type reading struct {
	manifest domain.Manifest
	module   []byte
	failure  *rt.BundleFailure
}

// readBundle reads raw as the runner reads a bundle.
func readBundle(raw []byte) (*reading, int64) {
	files, err := extractBundle(raw)
	if err != nil {
		return &reading{failure: &rt.BundleFailure{Type: "BundleError", Message: err.Error()}}, 0
	}
	manifest, err := domain.ParseManifest(files["manifest.json"])
	if err != nil {
		return &reading{failure: &rt.BundleFailure{Type: "ManifestError", Message: err.Error()}}, 0
	}
	module := files[entryFile]
	if len(module) == 0 {
		return &reading{failure: &rt.BundleFailure{Type: "BundleError", Message: "bundle missing " + entryFile}}, 0
	}
	return &reading{manifest: manifest, module: module}, int64(len(module))
}
