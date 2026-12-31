package runtime

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// modulesBundle is a bundle of function.js and modules, by the name they are
// imported by, as a publish freezes them.
func modulesBundle(t *testing.T, function string, modules map[string]string) []byte {
	t.Helper()
	files := map[string][]byte{"function.js": []byte(function)}
	imports := map[string]domain.ManifestImport{}
	for name, code := range modules {
		files["lib/"+name+".js"] = []byte(code)
		imports[name] = domain.ManifestImport{Path: "lib/" + name + ".js"}
	}
	manifest := importTestManifest(imports)
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	files["manifest.json"] = raw
	resolved, err := bundle.NewResolver(bundle.ResolverOptions{}).Resolve(t.Context(), manifest, files)
	if err != nil {
		t.Fatal(err)
	}
	packed, _, _, err := bundle.BuildCanonical(resolved.Files)
	if err != nil {
		t.Fatal(err)
	}
	return packed
}

// What a module declares is its own, as in an ES module: function.js and the
// other modules may use the same names, and do not see its private ones.
func TestEachModuleHasItsOwnScope(t *testing.T) {
	for _, tc := range []struct {
		name, function string
		modules        map[string]string
		want           string
	}{
		{
			"the name of an export imported as it is",
			"import { NAME } from \"a\";\nexport default () => ({ statusCode: 200, body: NAME });",
			map[string]string{"a": `export const NAME = "a";`},
			"a",
		},
		{
			"the same names in two modules and function.js",
			"import { get } from \"a\";\nimport { get as other } from \"b\";\nconst value = \"f\"; class K {}\nexport default () => ({ statusCode: 200, body: value + get() + other() });",
			map[string]string{
				"a": "const value = \"a\"; class K {}\nexport function get() { return value; }",
				"b": "const value = \"b\"; let K = 1;\nexport const get = () => value;",
			},
			"fab",
		},
		{
			"the private names of a module",
			"import \"a\";\nexport default () => ({ statusCode: 200, body: typeof hidden + typeof helper });",
			map[string]string{"a": "var hidden = 1;\nfunction helper() {}"},
			"undefinedundefined",
		},
		{
			"exports used inside their module, also before they are declared",
			"import { K, twice } from \"a\";\nexport default () => ({ statusCode: 200, body: twice(\"x\") + new K().name() });",
			map[string]string{"a": "const early = once(\"-\");\nexport function twice(s) { return once(s) + early + once(s); }\nexport function once(s) { return s; }\nexport class K { name() { return K.label; } }\nK.label = \"k\";"},
			"x-xk",
		},
		{
			"a module that imports a module",
			"import { a } from \"a\";\nexport default () => ({ statusCode: 200, body: a });",
			map[string]string{
				"a": "import { b } from \"b\";\nconst v = \"a\";\nexport const a = v + b;",
				"b": "const v = \"b\";\nexport const b = v; // no newline ends this file",
			},
			"ab",
		},
		{
			"two modules that import each other",
			"import { a } from \"a\";\nexport default () => ({ statusCode: 200, body: a() });",
			map[string]string{
				"a": "import * as other from \"b\";\nconst v = \"a\";\nexport function name() { return v; }\nexport function a() { return v + other.b(); }",
				"b": "import * as other from \"a\";\nconst v = \"b\";\nexport function b() { return v + other.name(); }",
			},
			"aba",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := New(Wiring{}, nil).Execute(t.Context(), modulesBundle(t, tc.function, tc.modules), invocationReq("api", nil, time.Now().Add(5*time.Second)))
			if out.Status != "success" || out.Result.Body != tc.want {
				t.Fatalf("answered %s %+v %+v, want %q", out.Status, out.Result, out.Error, tc.want)
			}
		})
	}
}

// A module that throws, or that does not compile, fails the run with its own
// error.
func TestAModuleThatFailsSaysWhy(t *testing.T) {
	for name, tc := range map[string][2]string{
		"throws":           {"\nthrow new Error(\"broken module\");", "broken module"},
		"does not compile": {"const = 1;", "SyntaxError"},
	} {
		t.Run(name, func(t *testing.T) {
			raw := modulesBundle(t, "import \"a\";\nexport default () => ({ statusCode: 200 });", map[string]string{"a": tc[0]})
			out := New(Wiring{}, nil).Execute(t.Context(), raw, invocationReq("api", nil, time.Now().Add(5*time.Second)))
			if out.Status != "error" || out.Error == nil || !strings.Contains(out.Error.Message, tc[1]) {
				t.Fatalf("answered %s %+v, want an error with %q", out.Status, out.Error, tc[1])
			}
		})
	}
}
