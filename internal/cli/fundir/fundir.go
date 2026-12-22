// Package fundir reads the directory of a function as cs sends or runs it:
// its manifest.json, the entry file of the runtime the manifest names, and
// the files its imports name by path. No file outside the directory is
// read, whatever the manifest says.
package fundir

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// Function is a function read from its directory.
type Function struct {
	// Dir is the directory it was read from.
	Dir string
	// Manifest is manifest.json. It is decoded, not validated: the control
	// plane and the runtimes validate it, with their own errors.
	Manifest domain.Manifest
	// Files are the files of the bundle by their path in it.
	Files map[string][]byte
}

// Runtime is the runtime the manifest names, cs-js when it names none.
func (f Function) Runtime() string { return domain.NormalizeRuntime(f.Manifest.Runtime) }

// Paths returns the paths of the files of the bundle, sorted.
func (f Function) Paths() []string {
	out := make([]string, 0, len(f.Files))
	for p := range f.Files {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// Read reads the function in dir.
func Read(dir string) (Function, error) {
	f := Function{Dir: dir, Files: map[string][]byte{}}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return f, failure.Wrap(err, "could not open the directory of the function "+dir, "")
	}
	defer func() { _ = root.Close() }()
	raw, err := root.ReadFile("manifest.json")
	if errors.Is(err, fs.ErrNotExist) {
		return f, failure.Usage("no manifest.json in "+dir, "name the directory of the function, or write one with cs fn init <dir>")
	}
	if err != nil {
		return f, failure.Wrap(err, "could not read "+filepath.Join(dir, "manifest.json"), "")
	}
	if err := json.Unmarshal(raw, &f.Manifest); err != nil {
		return f, failure.Wrap(err, filepath.Join(dir, "manifest.json")+" is not valid JSON", "fix the manifest")
	}
	if !domain.IsKnownRuntime(f.Manifest.Runtime) {
		return f, failure.Usage(fmt.Sprintf("the manifest names an unknown runtime %q", f.Manifest.Runtime),
			"use one of "+strings.Join(domain.SupportedManifestRuntimes, ", "))
	}
	f.Files["manifest.json"] = raw
	entry := bundle.EntryFile(f.Runtime())
	paths := []string{entry}
	for _, imp := range f.Manifest.Imports {
		if imp.Path != "" {
			paths = append(paths, imp.Path)
		}
	}
	for _, p := range paths {
		if _, done := f.Files[p]; done {
			continue
		}
		data, err := root.ReadFile(filepath.FromSlash(p))
		switch {
		case errors.Is(err, fs.ErrNotExist) && p == entry:
			return f, failure.Usage(fmt.Sprintf("no %s in %s", entry, dir), entryHint(f.Runtime(), entry))
		case err != nil:
			return f, failure.Wrap(err, fmt.Sprintf("could not read %s, which the manifest names", p), "keep the files of the function in its directory")
		}
		f.Files[p] = data
	}
	return f, nil
}

func entryHint(runtime, entry string) string {
	if runtime == domain.RuntimeCSWASM {
		return "build " + entry + " from the source of the function; see its README.md"
	}
	return "a " + runtime + " function keeps its code in " + entry
}
