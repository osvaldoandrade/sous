// Package spec holds the JSON Schema of manifest.json, which authors and
// their editors validate manifests with. The test keeps it true to the
// control plane: the manifests the repository ships pass it, the schema and
// Manifest.Validate accept and refuse the same manifests, and the schema
// has every field of domain.Manifest.
package spec

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/internal/domain"
)

func loadSchema(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile("cs.function.script.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var schema map[string]any
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatalf("the schema is not JSON: %v", err)
	}
	return schema
}

// shippedManifests are the manifests of the examples and of the scaffolds of
// cs fn init, by path.
func shippedManifests(t *testing.T) map[string][]byte {
	t.Helper()
	var paths []string
	for _, pattern := range []string{"../examples/*/manifest.json", "../internal/cli/templates/files/*/*/manifest.json"} {
		found, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		paths = append(paths, found...)
	}
	if len(paths) < 5 {
		t.Fatalf("found %d manifests: %v", len(paths), paths)
	}
	out := map[string][]byte{}
	for _, p := range paths {
		raw, err := os.ReadFile(p) //nolint:gosec // G304: a manifest of the repository, found by the glob
		if err != nil {
			t.Fatal(err)
		}
		out[p] = raw
	}
	return out
}

func TestTheShippedManifestsAreValid(t *testing.T) {
	schema := loadSchema(t)
	for path, raw := range shippedManifests(t) {
		var doc any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if problems := validate(schema, doc, "$"); len(problems) > 0 {
			t.Errorf("%s does not pass the schema: %v", path, problems)
		}
		if _, err := domain.ParseManifest(raw); err != nil {
			t.Errorf("%s does not pass Manifest.Validate: %v", path, err)
		}
	}
}

// variants changes a valid manifest, as a JSON object, in the ways that the
// rules of Manifest.Validate tell apart.
var variants = map[string]func(m map[string]any){
	"unknown field":         func(m map[string]any) { m["description"] = "extra" },
	"no name":               func(m map[string]any) { delete(m, "name") },
	"wrong schema":          func(m map[string]any) { m["schema"] = "cs.function.script.v2" },
	"no schema":             func(m map[string]any) { delete(m, "schema") },
	"no runtime":            func(m map[string]any) { delete(m, "runtime") },
	"empty runtime":         func(m map[string]any) { m["runtime"] = "" },
	"python":                func(m map[string]any) { m["runtime"] = "cs-python" },
	"wasm":                  func(m map[string]any) { m["runtime"] = "cs-wasm" },
	"unknown runtime":       func(m map[string]any) { m["runtime"] = "cs-ruby" },
	"runtime version":       func(m map[string]any) { m["runtimeVersion"] = "python3.12" },
	"bad runtime version":   func(m map[string]any) { m["runtimeVersion"] = "3.12" },
	"empty runtime version": func(m map[string]any) { m["runtimeVersion"] = "" },
	"no entry":              func(m map[string]any) { delete(m, "entry") },
	"entry with a space":    func(m map[string]any) { m["entry"] = "my function.js" },
	"entry in a folder":     func(m map[string]any) { m["entry"] = "src/index.js" },
	"other handler":         func(m map[string]any) { m["handler"] = "main" },
	"no limits":             func(m map[string]any) { delete(m, "limits") },
	"timeout 0":             func(m map[string]any) { limits(m)["timeoutMs"] = 0 },
	"timeout too long":      func(m map[string]any) { limits(m)["timeoutMs"] = 900001 },
	"memory too small":      func(m map[string]any) { limits(m)["memoryMb"] = 8 },
	"memory most":           func(m map[string]any) { limits(m)["memoryMb"] = 4096 },
	"concurrency 0":         func(m map[string]any) { limits(m)["maxConcurrency"] = 0 },
	"concurrency 101":       func(m map[string]any) { limits(m)["maxConcurrency"] = 101 },
	"no kv":                 func(m map[string]any) { delete(caps(m), "kv") },
	"kv ops null":           func(m map[string]any) { caps(m)["kv"].(map[string]any)["ops"] = nil },
	"kv op put":             func(m map[string]any) { caps(m)["kv"].(map[string]any)["ops"] = []any{"put"} },
	"kv op incr":            func(m map[string]any) { caps(m)["kv"].(map[string]any)["ops"] = []any{"get", "incr"} },
	"kv op setIf":           func(m map[string]any) { caps(m)["kv"].(map[string]any)["ops"] = []any{"setIf"} },
	"kv op setif":           func(m map[string]any) { caps(m)["kv"].(map[string]any)["ops"] = []any{"setif"} },
	"kv every op": func(m map[string]any) {
		caps(m)["kv"].(map[string]any)["ops"] = []any{"get", "set", "del", "incr", "setIf"}
	},
	"kv six ops": func(m map[string]any) {
		caps(m)["kv"].(map[string]any)["ops"] = []any{"get", "set", "del", "incr", "setIf", "get"}
	},
	"kv empty prefix":    func(m map[string]any) { caps(m)["kv"].(map[string]any)["prefixes"] = []any{""} },
	"kv 65 prefixes":     func(m map[string]any) { caps(m)["kv"].(map[string]any)["prefixes"] = repeat("p:", 65) },
	"no publishTopics":   func(m map[string]any) { delete(caps(m)["codeq"].(map[string]any), "publishTopics") },
	"reserved topic":     func(m map[string]any) { caps(m)["codeq"].(map[string]any)["publishTopics"] = []any{"cs.invoke"} },
	"topic":              func(m map[string]any) { caps(m)["codeq"].(map[string]any)["publishTopics"] = []any{"orders.created"} },
	"no allowHosts":      func(m map[string]any) { delete(caps(m)["http"].(map[string]any), "allowHosts") },
	"http timeout 0":     func(m map[string]any) { caps(m)["http"].(map[string]any)["timeoutMs"] = 0 },
	"http timeout 30001": func(m map[string]any) { caps(m)["http"].(map[string]any)["timeoutMs"] = 30001 },
	"import by url": func(m map[string]any) {
		m["imports"] = map[string]any{"zod": map[string]any{"url": "https://esm.sh/zod"}}
	},
	"import by path": func(m map[string]any) { m["imports"] = map[string]any{"zod": map[string]any{"path": "lib/zod.js"}} },
	"import with integrity": func(m map[string]any) {
		m["imports"] = map[string]any{"zod": map[string]any{"path": "z.js", "integrity": "sha384-abc"}}
	},
	"import with both": func(m map[string]any) {
		m["imports"] = map[string]any{"zod": map[string]any{"url": "https://x", "path": "z.js"}}
	},
	"import with neither": func(m map[string]any) { m["imports"] = map[string]any{"zod": map[string]any{}} },
	"import with empty url": func(m map[string]any) {
		m["imports"] = map[string]any{"zod": map[string]any{"url": "", "path": "z.js"}}
	},
	"import with md5": func(m map[string]any) {
		m["imports"] = map[string]any{"zod": map[string]any{"path": "z.js", "integrity": "md5-abc"}}
	},
	"import of empty name": func(m map[string]any) { m["imports"] = map[string]any{" ": map[string]any{"path": "z.js"}} },
	"invoke": func(m map[string]any) {
		caps(m)["invoke"] = map[string]any{"functions": []any{"notify", "billing/charge"}}
	},
	"invoke nothing":           func(m map[string]any) { caps(m)["invoke"] = map[string]any{"functions": []any{}} },
	"invoke without functions": func(m map[string]any) { caps(m)["invoke"] = map[string]any{} },
	"invoke functions null":    func(m map[string]any) { caps(m)["invoke"] = map[string]any{"functions": nil} },
	"invoke an alias":          func(m map[string]any) { caps(m)["invoke"] = map[string]any{"functions": []any{"notify@prod"}} },
	"invoke a bad name":        func(m map[string]any) { caps(m)["invoke"] = map[string]any{"functions": []any{"No"}} },
	"invoke a bad namespace": func(m map[string]any) {
		caps(m)["invoke"] = map[string]any{"functions": []any{"Billing/charge"}}
	},
	"invoke 65 functions": func(m map[string]any) { caps(m)["invoke"] = map[string]any{"functions": repeat("fn", 65)} },
	"cadence domains": func(m map[string]any) {
		caps(m)["cadence"] = map[string]any{"domains": []any{"orders", "billing"}}
	},
	"cadence no domain":       func(m map[string]any) { caps(m)["cadence"] = map[string]any{"domains": []any{}} },
	"cadence without domains": func(m map[string]any) { caps(m)["cadence"] = map[string]any{} },
	"cadence domains null":    func(m map[string]any) { caps(m)["cadence"] = map[string]any{"domains": nil} },
	"cadence empty domain":    func(m map[string]any) { caps(m)["cadence"] = map[string]any{"domains": []any{""}} },
	"cadence blank domain":    func(m map[string]any) { caps(m)["cadence"] = map[string]any{"domains": []any{" \t"}} },
	"cadence long domain": func(m map[string]any) {
		caps(m)["cadence"] = map[string]any{"domains": []any{strings.Repeat("d", 257)}}
	},
	"cadence 64 domains":      func(m map[string]any) { caps(m)["cadence"] = map[string]any{"domains": repeat("d", 64)} },
	"cadence 65 domains":      func(m map[string]any) { caps(m)["cadence"] = map[string]any{"domains": repeat("d", 65)} },
	"cadence domain number":   func(m map[string]any) { caps(m)["cadence"] = map[string]any{"domains": []any{7}} },
	"cadence not object":      func(m map[string]any) { caps(m)["cadence"] = []any{"orders"} },
	"workflow":                func(m map[string]any) { m["cadence"] = map[string]any{"kind": "workflow"} },
	"cadence without kind":    func(m map[string]any) { m["cadence"] = map[string]any{} },
	"capabilities not object": func(m map[string]any) { m["capabilities"] = "all" },
	"durability sync":         func(m map[string]any) { m["durability"] = "sync" },
	"durability async":        func(m map[string]any) { m["durability"] = "async" },
	"empty durability":        func(m map[string]any) { m["durability"] = "" },
	"durability in capitals":  func(m map[string]any) { m["durability"] = "ASYNC" },
	"unknown durability":      func(m map[string]any) { m["durability"] = "eventual" },
	"sampling empty":          func(m map[string]any) { m["sampling"] = map[string]any{} },
	"sampling always":         func(m map[string]any) { m["sampling"] = map[string]any{"mode": "always"} },
	"sampling empty mode":     func(m map[string]any) { m["sampling"] = map[string]any{"mode": "", "headPerMinute": 3} },
	"sampling head":           func(m map[string]any) { m["sampling"] = map[string]any{"mode": "head", "headPerMinute": 50} },
	"sampling head 0":         func(m map[string]any) { m["sampling"] = map[string]any{"mode": "head", "headPerMinute": 0} },
	"sampling head no rate":   func(m map[string]any) { m["sampling"] = map[string]any{"mode": "head"} },
	"sampling head half":      func(m map[string]any) { m["sampling"] = map[string]any{"mode": "head", "headPerMinute": 1.5} },
	"sampling tail errors":    func(m map[string]any) { m["sampling"] = map[string]any{"mode": "tail", "tailOnError": true} },
	"sampling tail slow":      func(m map[string]any) { m["sampling"] = map[string]any{"mode": "tail", "tailOnSlowMs": 250} },
	"sampling tail both": func(m map[string]any) {
		m["sampling"] = map[string]any{"mode": "tail", "tailOnError": true, "tailOnSlowMs": 250}
	},
	"sampling tail no rule": func(m map[string]any) { m["sampling"] = map[string]any{"mode": "tail"} },
	"sampling tail false": func(m map[string]any) {
		m["sampling"] = map[string]any{"mode": "tail", "tailOnError": false, "tailOnSlowMs": 0}
	},
	"sampling tail negative": func(m map[string]any) {
		m["sampling"] = map[string]any{"mode": "tail", "tailOnError": true, "tailOnSlowMs": -1}
	},
	"sampling probabilistic":   func(m map[string]any) { m["sampling"] = map[string]any{"mode": "probabilistic", "probability": 0.05} },
	"sampling probability 0":   func(m map[string]any) { m["sampling"] = map[string]any{"mode": "probabilistic"} },
	"sampling probability 1.5": func(m map[string]any) { m["sampling"] = map[string]any{"mode": "probabilistic", "probability": 1.5} },
	"sampling in capitals":     func(m map[string]any) { m["sampling"] = map[string]any{"mode": "HEAD", "headPerMinute": 5} },
	"sampling unknown mode":    func(m map[string]any) { m["sampling"] = map[string]any{"mode": "sometimes"} },
	"sampling not object":      func(m map[string]any) { m["sampling"] = "tail" },
	"logs at the end":          func(m map[string]any) { m["logs"] = "end" },
	"live logs":                func(m map[string]any) { m["logs"] = "live" },
	"empty logs":               func(m map[string]any) { m["logs"] = "" },
	"logs in capitals":         func(m map[string]any) { m["logs"] = "LIVE" },
	"unknown logs":             func(m map[string]any) { m["logs"] = "stream" },
}

func limits(m map[string]any) map[string]any { return m["limits"].(map[string]any) }
func caps(m map[string]any) map[string]any   { return m["capabilities"].(map[string]any) }

func repeat(s string, n int) []any {
	out := make([]any, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%d", s, i)
	}
	return out
}

// The schema accepts what Manifest.Validate accepts and refuses what it
// refuses, for each variant of each shipped manifest.
func TestTheSchemaAndTheValidatorAgree(t *testing.T) {
	schema := loadSchema(t)
	for path, raw := range shippedManifests(t) {
		for _, name := range slices.Sorted(maps.Keys(variants)) {
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				t.Fatal(err)
			}
			variants[name](m)
			changed, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			var doc any
			_ = json.Unmarshal(changed, &doc)
			schemaOK := len(validate(schema, doc, "$")) == 0
			_, validateErr := domain.ParseManifest(changed)
			if schemaOK != (validateErr == nil) {
				t.Errorf("%s, %s: the schema accepts it: %t; Manifest.Validate says %v", path, name, schemaOK, validateErr)
			}
		}
	}
}

// The schema has every field of domain.Manifest, and nothing else but name.
func TestTheSchemaHasEveryFieldOfTheManifest(t *testing.T) {
	inGo := jsonPaths(reflect.TypeFor[domain.Manifest](), "")
	inSchema := schemaPaths(loadSchema(t), "")
	inSchema = slices.DeleteFunc(inSchema, func(p string) bool { return p == "name" })
	slices.Sort(inGo)
	slices.Sort(inSchema)
	if !slices.Equal(inGo, inSchema) {
		t.Errorf("the fields differ:\n domain.Manifest: %v\n schema:          %v", inGo, inSchema)
	}
}

// jsonPaths lists the JSON fields of typ and of the structs in it, as
// dotted paths; "*" stands for the keys of a map.
func jsonPaths(typ reflect.Type, prefix string) []string {
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	switch typ.Kind() {
	case reflect.Map:
		return jsonPaths(typ.Elem(), prefix+"*.")
	case reflect.Struct:
	default:
		return nil
	}
	var out []string
	for i := range typ.NumField() {
		f := typ.Field(i)
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if !f.IsExported() || name == "-" || name == "" {
			continue
		}
		out = append(out, prefix+name)
		out = append(out, jsonPaths(f.Type, prefix+name+".")...)
	}
	return out
}

// schemaPaths lists the properties of schema and of the schemas in it, as
// jsonPaths does.
func schemaPaths(schema map[string]any, prefix string) []string {
	var out []string
	if props, ok := schema["properties"].(map[string]any); ok {
		for name, p := range props {
			out = append(out, prefix+name)
			sub, _ := p.(map[string]any)
			out = append(out, schemaPaths(sub, prefix+name+".")...)
		}
	}
	if extra, ok := schema["additionalProperties"].(map[string]any); ok {
		out = append(out, schemaPaths(extra, prefix+"*.")...)
	}
	return out
}

// validate checks doc against the subset of JSON Schema 2020-12 that the
// schema uses, and refuses a keyword it does not know, so that no rule of
// the schema goes unchecked. It returns the problems it found.
func validate(schema map[string]any, doc any, at string) []string {
	var problems []string
	fail := func(format string, args ...any) { problems = append(problems, at+": "+fmt.Sprintf(format, args...)) }
	for _, key := range slices.Sorted(maps.Keys(schema)) {
		rule := schema[key]
		switch key {
		case "$schema", "$id", "title", "description":
		case "type":
			if !hasType(doc, rule.(string)) {
				fail("not a %s", rule)
			}
		case "const":
			if !reflect.DeepEqual(doc, rule) {
				fail("not %v", rule)
			}
		case "enum":
			if !slices.ContainsFunc(rule.([]any), func(v any) bool { return reflect.DeepEqual(v, doc) }) {
				fail("not one of %v", rule)
			}
		case "required":
			obj, _ := doc.(map[string]any)
			for _, name := range rule.([]any) {
				if _, ok := obj[name.(string)]; obj != nil && !ok {
					fail("no %s", name)
				}
			}
		case "properties", "additionalProperties", "propertyNames", "maxProperties":
			problems = append(problems, validateObject(schema, key, doc, at)...)
		case "items":
			arr, _ := doc.([]any)
			for i, v := range arr {
				problems = append(problems, validate(rule.(map[string]any), v, fmt.Sprintf("%s[%d]", at, i))...)
			}
		case "minItems", "maxItems":
			if arr, ok := doc.([]any); ok && !within(key, float64(len(arr)), rule) {
				fail("%d items breaks %s %v", len(arr), key, rule)
			}
		case "minLength", "maxLength":
			if s, ok := doc.(string); ok && !within(key, float64(utf8.RuneCountInString(s)), rule) {
				fail("length %d breaks %s %v", utf8.RuneCountInString(s), key, rule)
			}
		case "minimum", "maximum":
			if n, ok := doc.(float64); ok && !within(key, n, rule) {
				fail("%v breaks %s %v", n, key, rule)
			}
		case "pattern":
			if s, ok := doc.(string); ok && !regexp.MustCompile(rule.(string)).MatchString(s) {
				fail("%q does not match %s", s, rule)
			}
		case "not":
			if len(validate(rule.(map[string]any), doc, at)) == 0 {
				fail("matches what it must not: %v", rule)
			}
		case "oneOf":
			passing := 0
			for _, branch := range rule.([]any) {
				if len(validate(branch.(map[string]any), doc, at)) == 0 {
					passing++
				}
			}
			if passing != 1 {
				fail("matches %d branches of oneOf, not 1", passing)
			}
		default:
			fail("the keyword %s is not one the test checks", key)
		}
	}
	return problems
}

// validateObject applies the object keyword key of schema to doc.
func validateObject(schema map[string]any, key string, doc any, at string) []string {
	obj, ok := doc.(map[string]any)
	if !ok {
		return nil
	}
	props, _ := schema["properties"].(map[string]any)
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(obj)) {
		v := obj[name]
		switch key {
		case "properties":
			if p, ok := props[name]; ok {
				problems = append(problems, validate(p.(map[string]any), v, at+"."+name)...)
			}
		case "additionalProperties":
			if _, ok := props[name]; ok {
				continue
			}
			switch extra := schema[key].(type) {
			case bool:
				if !extra {
					problems = append(problems, at+": "+name+" is not a property the schema allows")
				}
			case map[string]any:
				problems = append(problems, validate(extra, v, at+"."+name)...)
			}
		case "propertyNames":
			problems = append(problems, validate(schema[key].(map[string]any), name, at+" key "+name)...)
		}
	}
	if key == "maxProperties" && !within(key, float64(len(obj)), schema[key]) {
		problems = append(problems, fmt.Sprintf("%s: %d properties breaks maxProperties %v", at, len(obj), schema[key]))
	}
	return problems
}

func hasType(doc any, typ string) bool {
	switch typ {
	case "object":
		_, ok := doc.(map[string]any)
		return ok
	case "array":
		_, ok := doc.([]any)
		return ok
	case "string":
		_, ok := doc.(string)
		return ok
	case "integer":
		n, ok := doc.(float64)
		return ok && n == math.Trunc(n)
	case "number":
		_, ok := doc.(float64)
		return ok
	case "boolean":
		_, ok := doc.(bool)
		return ok
	}
	panic("hasType: " + typ)
}

// within reports whether n keeps to the bound key sets to limit.
func within(key string, n float64, limit any) bool {
	if strings.HasPrefix(key, "min") {
		return n >= limit.(float64)
	}
	return n <= limit.(float64)
}

// The reference page of the wiki transcribes the schema verbatim.
func TestTheWikiTranscribesTheSchema(t *testing.T) {
	schema, err := os.ReadFile("cs.function.script.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	page, err := os.ReadFile("../wiki/Reference-Schemas.md")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(page), "```json\n"+string(schema)+"```\n") {
		t.Error("wiki/Reference-Schemas.md does not transcribe spec/cs.function.script.v1.json as it is")
	}
}
