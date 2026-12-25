package runtime

import (
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// jsBundle is what the cs-js runner reads from a bundle (ReadBundle): the
// manifest of every bundle, and of a cs-js function its files and its frozen
// import map too. It is read from the bytes alone, and nothing changes it:
// the invocations of the bundle share it.
type jsBundle struct {
	// failure is why the bundle runs on no runtime: it, or its manifest,
	// cannot be read.
	failure  *BundleFailure
	manifest domain.Manifest
	// unfit is why the bundle of a cs-js function cannot run, when its files
	// or its import map cannot be read.
	unfit *BundleFailure
	// files and importMap are those of a cs-js function.
	files     map[string][]byte
	importMap bundle.FrozenImportMap
}

// readJSBundle reads raw as the cs-js runner reads a bundle. The bundle is
// checked whole, but the files of a function of another runtime, which goes
// to that runtime as it is, are not read here.
func readJSBundle(raw []byte) (*jsBundle, int64) {
	files, whole, err := bundle.ExtractForRuntime(raw, func(runtime string) bool { return !isCSJS(runtime) })
	if err != nil {
		return &jsBundle{failure: &BundleFailure{Type: "BundleError", Message: err.Error()}}, 0
	}
	manifest, err := domain.ParseManifest(files["manifest.json"])
	if err != nil {
		return &jsBundle{failure: &BundleFailure{Type: "ManifestError", Message: err.Error()}}, 0
	}
	b := &jsBundle{manifest: manifest}
	if !isCSJS(manifest.Runtime) {
		return b, 0
	}
	if !whole {
		// A bundle whose manifests named another runtime first.
		if files, err = bundle.ExtractTar(raw); err != nil {
			b.unfit = &BundleFailure{Type: "BundleError", Message: err.Error()}
			return b, 0
		}
	}
	// E5.01: the frozen import map, if any, lets the runtime satisfy bare
	// specifiers locally. LoadImportMap returns an empty map when
	// import-map.json is absent — the v0.1 single-file path.
	importMap, err := bundle.LoadImportMap(files)
	if err != nil {
		b.unfit = &BundleFailure{Type: "ImportMapError", Message: err.Error()}
		return b, 0
	}
	b.files, b.importMap = files, importMap
	var size int64
	for _, content := range files {
		size += int64(len(content))
	}
	return b, size
}
