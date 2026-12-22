// Package templates packages the function scaffolds shipped by `cs fn init`.
//
// The templates of a runtime are the subdirectories of files/<runtime>, such
// as files/cs-js/http-handler. Each holds a manifest.json, the entry file of
// its runtime when it can be written by hand (function.js, function.py), and
// a README.md whose first non-empty line is the description that
// `cs fn init --list` shows.
//
// Template files may reference the placeholders `{{.Name}}`, which the CLI
// replaces with the function's name, and `{{.SDKVersion}}`, the version of
// the packages for function authors a new function depends on.
package templates

import (
	"embed"
	"fmt"
	"io/fs"
	"regexp"
	"sort"
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime/types"
)

//go:embed all:files
var embedded embed.FS

const root = "files"

// Default is the template `cs fn init` writes when none is named. Every
// runtime has it.
const Default = "http-handler"

// Variables substituted into template files.
type Variables struct {
	Name string
	// SDKVersion is the requirement on the packages for function authors,
	// such as the crate sous-function, as SDKVersion makes it; empty is
	// "*", any version.
	SDKVersion string
}

// The tag of a release, v1.2.3 or v1.2.3-rc.1, and the end of a
// pseudo-version of Go, which names a commit and no release:
// -0.20261222103000-0123456789ab.
const (
	releasePattern = `^v(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)$`
	pseudoPattern  = `\d{14}-[0-9a-f]{12}$`
)

// SDKVersion is the version of the packages for function authors that a
// function the CLI of version cliVersion writes depends on: the release of
// the CLI, since the packages are published under the tag of each release,
// such as "0.4.0" for v0.4.0; or "*", any version, for a CLI that is not a
// release.
func SDKVersion(cliVersion string) string {
	m := regexp.MustCompile(releasePattern).FindStringSubmatch(cliVersion)
	if m == nil || regexp.MustCompile(pseudoPattern).MatchString(cliVersion) {
		return "*"
	}
	return m[1]
}

// Runtimes returns the runtimes that have templates, as manifests name
// them, in deterministic order.
func Runtimes() []string {
	return dirs(root)
}

// Names returns the templates of runtime in deterministic order.
func Names(runtime string) []string {
	return dirs(root + "/" + runtime)
}

func dirs(path string) []string {
	entries, err := fs.ReadDir(embedded, path)
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out
}

// Exists reports whether runtime has the template name.
func Exists(runtime, name string) bool {
	for _, n := range Names(runtime) {
		if n == name {
			return true
		}
	}
	return false
}

// Description returns the first non-empty line of the template's README.md,
// or an empty string when no README is present.
func Description(runtime, name string) string {
	raw, err := embedded.ReadFile(root + "/" + runtime + "/" + name + "/README.md")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			return line
		}
	}
	return ""
}

// Render returns the rendered files of the template, keyed by filename,
// with `{{.Name}}` and `{{.SDKVersion}}` substituted, and the type
// declarations of its runtime: cs.d.ts for cs-js, and for cs-python
// cs_python.pyi written as cs.pyi, the name under which an editor finds the
// module cs. The README.md is included so that consumers may write it
// alongside the scaffold; callers that want only the runnable bundle can
// drop it.
func Render(runtime, name string, vars Variables) (map[string][]byte, error) {
	if !Exists(runtime, name) {
		return nil, fmt.Errorf("unknown template %q of %s (available: %s)", name, runtime, strings.Join(Names(runtime), ", "))
	}
	out := make(map[string][]byte)
	dir := root + "/" + runtime + "/" + name
	err := fs.WalkDir(embedded, dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		raw, err := embedded.ReadFile(path)
		if err != nil {
			return err
		}
		rel := strings.TrimPrefix(path, dir+"/")
		out[rel] = []byte(substitute(string(raw), vars))
		return nil
	})
	if err != nil {
		return nil, err
	}
	// The declarations of what the runtime gives the function, for an
	// editor. They stay out of the bundle, which holds only the manifest and
	// the entry file.
	if file, decl := Types(runtime); file != "" {
		out[file] = decl
	}
	return out, nil
}

// Types returns the file of the type declarations of runtime and its
// content, or "" for a runtime without one.
func Types(runtime string) (string, []byte) {
	switch runtime {
	case domain.RuntimeCSJS:
		return "cs.d.ts", append([]byte(nil), types.JavaScript...)
	case domain.RuntimeCSPython:
		return "cs.pyi", append([]byte(nil), types.Python...)
	default:
		return "", nil
	}
}

func substitute(s string, vars Variables) string {
	sdk := vars.SDKVersion
	if sdk == "" {
		sdk = "*"
	}
	return strings.NewReplacer("{{.Name}}", vars.Name, "{{.SDKVersion}}", sdk).Replace(s)
}
