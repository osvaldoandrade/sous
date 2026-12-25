package runtime

import (
	"errors"
	"regexp"
	"strings"

	"github.com/dop251/goja"
)

var (
	exportDefaultNamedRegex = regexp.MustCompile(`export\s+default\s+(async\s+)?function\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(`)
	exportDefaultAnonRegex  = regexp.MustCompile(`export\s+default\s+(async\s+)?function\s*\(`)
)

// errNoHandler is the failure of a function.js that has no default handler.
var errNoHandler = errors.New("default handler not found")

// loadHandler runs function.js in rt and returns its default handler.
// programs compiles function.js and the modules it imports once for their
// content, and rt runs what it compiled.
//
// The import map and the files of b come from the bundle and let
// bare-specifier imports resolve against the frozen deps/ subtree (E5.01)
// instead of failing to parse; a bundle without imports has an empty map, in
// which case the runtime behaves exactly like the v0.1 single-file path.
// opened holds the digests of the code of the bundle.
func loadHandler(rt *goja.Runtime, programs jsPrograms, opened *OpenBundle, b *jsBundle) (goja.Callable, error) {
	if err := bindImports(rt, programs, opened, b); err != nil {
		return nil, err
	}
	if _, err := programs.function(opened, b.files["function.js"]).run(rt); err != nil {
		return nil, err
	}
	h := rt.Get("__cs_default")
	if goja.IsUndefined(h) || goja.IsNull(h) {
		exportsObj := rt.Get("exports")
		if obj := exportsObj.ToObject(rt); obj != nil {
			h = obj.Get("default")
		}
	}
	handler, ok := goja.AssertFunction(h)
	if !ok {
		return nil, errNoHandler
	}
	return handler, nil
}

// transformESModule turns the default export of function.js into a global,
// __cs_default, that the runtime calls. A module that exports nothing by
// default may still assign exports.default.
func transformESModule(src string) string {
	trimmed := strings.TrimSpace(src)
	if !strings.Contains(trimmed, "export default") {
		return src + "\nif (typeof exports !== 'undefined' && exports.default) { globalThis.__cs_default = exports.default; }\n"
	}
	if match := exportDefaultNamedRegex.FindStringSubmatch(src); len(match) > 2 {
		name := match[2]
		replaced := exportDefaultNamedRegex.ReplaceAllString(src, "${1}function "+name+"(")
		return replaced + "\nglobalThis.__cs_default = " + name + ";\n"
	}
	if exportDefaultAnonRegex.MatchString(src) {
		replaced := exportDefaultAnonRegex.ReplaceAllString(src, "const __cs_default = ${1}function(")
		return replaced + "\nglobalThis.__cs_default = __cs_default;\n"
	}
	replaced := strings.Replace(src, "export default", "const __cs_default =", 1)
	return replaced + "\nglobalThis.__cs_default = __cs_default;\n"
}
