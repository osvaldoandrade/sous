package python

import (
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// reading is what the runner reads from a bundle (rt.ReadBundle): its
// manifest and its files, which the scratch directory of every interpreter
// of the function is written from, or why its function cannot run. It is
// read from the bytes alone, and nothing changes it: the invocations of the
// bundle share it.
type reading struct {
	manifest domain.Manifest
	files    map[string][]byte
	failure  *rt.BundleFailure
}

// readBundle reads raw as the runner reads a bundle.
func readBundle(raw []byte) (*reading, int64) {
	files, err := bundle.ExtractTar(raw)
	if err != nil {
		return &reading{failure: &rt.BundleFailure{Type: "BundleError", Message: err.Error()}}, 0
	}
	manifest, err := domain.ParseManifest(files["manifest.json"])
	if err != nil {
		return &reading{failure: &rt.BundleFailure{Type: "ManifestError", Message: err.Error()}}, 0
	}
	if len(files[entryFile]) == 0 {
		return &reading{failure: &rt.BundleFailure{Type: "BundleError", Message: "bundle missing " + entryFile}}, 0
	}
	var size int64
	for _, content := range files {
		size += int64(len(content))
	}
	return &reading{manifest: manifest, files: files}, size
}
