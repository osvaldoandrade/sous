// Package openapitest checks the OpenAPI document of internal/api/openapi
// against the routers and the Go types it describes. The roles call it from
// their own tests, because their routers cannot be built from outside them.
package openapitest

import (
	"context"
	"encoding"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/api/openapi"
)

// The servers of the document. A path is served by the servers its path item
// names, or by both when it names none.
const (
	ControlServer = "http://localhost:8080"
	GatewayServer = "http://localhost:8081"
)

// WildcardParam is the path parameter that stands for chi's trailing
// wildcard, which OpenAPI cannot express.
const WildcardParam = "path"

// openAPIMethods are the methods a path item can describe.
var openAPIMethods = []string{"get", "put", "post", "delete", "options", "head", "patch", "trace"}

// chiMethods are the methods chi registers a route for when it is registered
// with Handle or HandleFunc.
var chiMethods = []string{"CONNECT", "DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT", "TRACE"}

var webMethods = []string{"GET", "POST", "PUT", "PATCH", "DELETE"}

// anyMethod lists the routes that answer every method, and the methods the
// document describes for each: GET for the metrics, which is what Prometheus
// sends, and for the gateway the methods web clients call functions with.
// A new route that answers every method fails the check until it is listed.
var anyMethod = map[string][]string{
	"/metrics": {"GET"},
	"/v1/web/{tenant}/{namespace}/{function}/{ref}":                         webMethods,
	"/v1/web/{tenant}/{namespace}/{function}/{ref}/{" + WildcardParam + "}": webMethods,
}

// Document is the OpenAPI document as JSON values. Callers must not change it.
type Document map[string]any

var (
	loadOnce sync.Once
	loaded   Document
	loadErr  error
)

// Load returns the document, parsed from the JSON that the handler serves.
func Load(t testing.TB) Document {
	t.Helper()
	loadOnce.Do(func() {
		raw, err := openapi.JSON()
		if err != nil {
			loadErr = err
			return
		}
		loadErr = json.Unmarshal(raw, &loaded)
	})
	if loadErr != nil {
		t.Fatalf("parse the OpenAPI document: %v", loadErr)
	}
	return loaded
}

// Resolve follows a local reference such as #/components/schemas/Error.
func (d Document) Resolve(ref string) (any, bool) {
	rest, ok := strings.CutPrefix(ref, "#/")
	if !ok {
		return nil, false
	}
	var node any = map[string]any(d)
	for _, token := range strings.Split(rest, "/") {
		token = strings.ReplaceAll(strings.ReplaceAll(token, "~1", "/"), "~0", "~")
		object, ok := node.(map[string]any)
		if !ok {
			return nil, false
		}
		if node, ok = object[token]; !ok {
			return nil, false
		}
	}
	return node, true
}

// Operation is one method of one path of the document.
type Operation struct {
	// Method is in upper case, as in HTTP.
	Method string
	Path   string
	Item   map[string]any
	Op     map[string]any
}

func (o Operation) String() string { return o.Method + " " + o.Path }

// Operations lists every operation, ordered by path and method.
func (d Document) Operations() []Operation {
	paths, _ := d["paths"].(map[string]any)
	var out []Operation
	for path, raw := range paths {
		item, _ := raw.(map[string]any)
		for _, method := range openAPIMethods {
			if op, ok := item[method].(map[string]any); ok {
				out = append(out, Operation{Method: strings.ToUpper(method), Path: path, Item: item, Op: op})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// Servers returns the URLs of the servers that serve the operation.
func (d Document) Servers(o Operation) []string {
	servers, ok := o.Op["servers"].([]any)
	if !ok {
		if servers, ok = o.Item["servers"].([]any); !ok {
			servers, _ = d["servers"].([]any)
		}
	}
	var urls []string
	for _, s := range servers {
		if server, ok := s.(map[string]any); ok {
			url, _ := server["url"].(string)
			urls = append(urls, url)
		}
	}
	return urls
}

// Secured reports whether the operation requires the bearer token. An empty
// requirement in the list makes the token optional, which no route does.
func (d Document) Secured(o Operation) bool {
	security, ok := o.Op["security"].([]any)
	if !ok {
		security, _ = d["security"].([]any)
	}
	if len(security) == 0 {
		return false
	}
	for _, requirement := range security {
		if r, _ := requirement.(map[string]any); len(r) == 0 {
			return false
		}
	}
	return true
}

var regexpParam = regexp.MustCompile(`\{([^{}:]+):[^{}]*\}`)

// DocumentPath writes a chi route pattern as an OpenAPI path: the trailing
// wildcard becomes the parameter WildcardParam, and the regular expressions of
// parameters are dropped.
func DocumentPath(route string) string {
	if strings.HasSuffix(route, "/*") {
		route = strings.TrimSuffix(route, "*") + "{" + WildcardParam + "}"
	}
	return regexpParam.ReplaceAllString(route, "{$1}")
}

// CheckRoutes reports every route of router that the document does not
// describe for server, and every operation the document describes for server
// that router does not register. It then sends each route a request without a
// token and checks that the document requires the token exactly where the
// router answers 401 CS_AUTHN_MISSING_TOKEN. Routes that answer every method
// are expected with the methods anyMethod gives.
func CheckRoutes(t testing.TB, router chi.Router, server string) {
	t.Helper()
	doc := Load(t)

	registered := map[string]map[string]bool{}
	err := chi.Walk(router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		path := DocumentPath(route)
		if registered[path] == nil {
			registered[path] = map[string]bool{}
		}
		registered[path][method] = true
		return nil
	})
	if err != nil {
		t.Fatalf("walk the router: %v", err)
	}

	var problems []string
	expected := map[string]bool{}
	for path, methods := range registered {
		toDocument, isListed := anyMethod[path]
		every := true
		for _, m := range chiMethods {
			every = every && methods[m]
		}
		switch {
		case every && !isListed:
			problems = append(problems, fmt.Sprintf("%s answers every method: list it in anyMethod (internal/api/openapi/openapitest) with the methods to document", path))
		case every:
			for _, m := range toDocument {
				expected[m+" "+path] = true
			}
		case isListed:
			problems = append(problems, fmt.Sprintf("%s is listed in anyMethod but does not answer every method", path))
			fallthrough
		default:
			for m := range methods {
				expected[m+" "+path] = true
			}
		}
	}

	documented := map[string]Operation{}
	for _, o := range doc.Operations() {
		if slices.Contains(doc.Servers(o), server) {
			documented[o.String()] = o
		}
	}

	var undocumented, unregistered []string
	for key := range expected {
		if _, ok := documented[key]; !ok {
			undocumented = append(undocumented, key)
		}
	}
	for key := range documented {
		if !expected[key] {
			unregistered = append(unregistered, key)
		}
	}
	problems = append(problems, section("registered but not documented", undocumented)...)
	problems = append(problems, section("documented but not registered", unregistered)...)

	var wrongSecurity []string
	for key, o := range documented {
		if !expected[key] {
			continue
		}
		requires := requiresToken(router, o.Method, o.Path)
		if requires != doc.Secured(o) {
			wrongSecurity = append(wrongSecurity, fmt.Sprintf("%s (the route requires a token: %t; the document: %t)", key, requires, doc.Secured(o)))
		}
	}
	problems = append(problems, section("security differs", wrongSecurity)...)

	if len(problems) > 0 {
		t.Errorf("the OpenAPI document and the router of %s disagree:\n%s", server, strings.Join(problems, "\n"))
	}
}

func section(title string, items []string) []string {
	if len(items) == 0 {
		return nil
	}
	sort.Strings(items)
	out := []string{title + ":"}
	for _, item := range items {
		out = append(out, "    "+item)
	}
	return out
}

var templateParam = regexp.MustCompile(`\{[^{}]+\}`)

// requiresToken sends a request without a token to the route of path, with
// every parameter set to "x", and tells whether the router refused it for the
// missing token.
func requiresToken(router http.Handler, method, path string) bool {
	req := httptest.NewRequestWithContext(context.Background(), method, templateParam.ReplaceAllString(path, "x"), nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		return false
	}
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	return env.Error.Code == "CS_AUTHN_MISSING_TOKEN"
}

// CheckSchema reports where components.schemas[name] and the Go type typ
// disagree: the properties against the JSON names of the fields, required
// properties that do not exist or that Go leaves out when empty, and the JSON
// types. It follows properties, items, additional properties and references
// into the nested types.
func CheckSchema(t testing.TB, name string, typ reflect.Type) {
	t.Helper()
	doc := Load(t)
	ref := "#/components/schemas/" + name
	if _, ok := doc.Resolve(ref); !ok {
		t.Errorf("%s does not exist", ref)
		return
	}
	c := &schemaChecker{doc: doc, seen: map[string]bool{}}
	c.check("", map[string]any{"$ref": ref}, typ)
	for _, p := range c.problems {
		t.Error(p)
	}
}

type schemaChecker struct {
	doc      Document
	seen     map[string]bool
	problems []string
}

func (c *schemaChecker) problemf(format string, args ...any) {
	c.problems = append(c.problems, fmt.Sprintf(format, args...))
}

func (c *schemaChecker) check(where string, raw any, typ reflect.Type) {
	schema, ok := raw.(map[string]any)
	if !ok {
		c.problemf("%s is not a schema", where)
		return
	}
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if ref, ok := schema["$ref"].(string); ok {
		key := ref + " " + typ.String()
		if c.seen[key] {
			return
		}
		c.seen[key] = true
		target, ok := c.doc.Resolve(ref)
		if !ok {
			c.problemf("%s: %s does not resolve", where, ref)
			return
		}
		c.check(ref, target, typ)
		return
	}
	// A value that may be null is written as oneOf a schema and null.
	for _, keyword := range []string{"oneOf", "anyOf"} {
		if branches, ok := schema[keyword].([]any); ok {
			var others []any
			for _, b := range branches {
				if branch, _ := b.(map[string]any); branch["type"] != "null" {
					others = append(others, b)
				}
			}
			if len(others) == 1 {
				c.check(where, others[0], typ)
			}
			return
		}
	}
	if typ.Kind() == reflect.Interface || marshalsItself(typ) {
		return
	}
	if want := jsonType(typ); want != "" && !schemaAllows(schema, want) {
		c.problemf("%s: %s is a JSON %s, the schema says %v", where, typ, want, schema["type"])
	}
	switch typ.Kind() {
	case reflect.Struct:
		c.checkStruct(where, schema, typ)
	case reflect.Slice, reflect.Array:
		if items, ok := schema["items"]; ok && typ.Elem().Kind() != reflect.Uint8 {
			c.check(where+"/items", items, typ.Elem())
		}
	case reflect.Map:
		if extra, ok := schema["additionalProperties"].(map[string]any); ok {
			c.check(where+"/additionalProperties", extra, typ.Elem())
		}
	default:
		// A scalar has no parts to check.
	}
}

func (c *schemaChecker) checkStruct(where string, schema map[string]any, typ reflect.Type) {
	properties, ok := schema["properties"].(map[string]any)
	if !ok {
		c.problemf("%s describes %s but has no properties", where, typ)
		return
	}
	fields := jsonFields(typ)
	for _, name := range sortedKeys(fields) {
		if _, ok := properties[name]; !ok {
			c.problemf("%s: %s has the field %q, the schema does not", where, typ, name)
		}
	}
	for _, name := range sortedKeys(properties) {
		if _, ok := fields[name]; !ok {
			c.problemf("%s: the schema has the property %q, %s does not", where, name, typ)
		}
	}
	required, _ := schema["required"].([]any)
	for _, r := range required {
		name, _ := r.(string)
		if _, ok := properties[name]; !ok {
			c.problemf("%s: %q is required but is not a property", where, name)
		} else if f, ok := fields[name]; ok && f.omitempty {
			c.problemf("%s: %q is required but %s leaves it out when it is empty", where, name, typ)
		}
	}
	for _, name := range sortedKeys(fields) {
		if property, ok := properties[name]; ok {
			c.check(where+"/properties/"+name, property, fields[name].typ)
		}
	}
}

type jsonField struct {
	name      string
	typ       reflect.Type
	omitempty bool
	depth     int
	tagged    bool
}

// jsonFields returns the fields encoding/json writes for a struct, by the
// names it gives them. Of fields that share a name, the least deeply embedded
// one wins, and at equal depth the only tagged one; otherwise none is written.
func jsonFields(typ reflect.Type) map[string]jsonField {
	byName := map[string][]jsonField{}
	for _, f := range collectFields(typ, 0) {
		byName[f.name] = append(byName[f.name], f)
	}
	out := map[string]jsonField{}
	for name, candidates := range byName {
		shallowest := slices.MinFunc(candidates, func(a, b jsonField) int { return a.depth - b.depth }).depth
		var top, tagged []jsonField
		for _, f := range candidates {
			if f.depth == shallowest {
				top = append(top, f)
				if f.tagged {
					tagged = append(tagged, f)
				}
			}
		}
		switch {
		case len(top) == 1:
			out[name] = top[0]
		case len(tagged) == 1:
			out[name] = tagged[0]
		}
	}
	return out
}

func collectFields(typ reflect.Type, depth int) []jsonField {
	var out []jsonField
	for i := range typ.NumField() {
		f := typ.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, options, _ := strings.Cut(tag, ",")
		inner := f.Type
		if inner.Kind() == reflect.Pointer {
			inner = inner.Elem()
		}
		if f.Anonymous {
			if !f.IsExported() && inner.Kind() != reflect.Struct {
				continue
			}
			if name == "" && inner.Kind() == reflect.Struct {
				out = append(out, collectFields(inner, depth+1)...)
				continue
			}
		} else if !f.IsExported() {
			continue
		}
		tagged := name != ""
		if !tagged {
			name = f.Name
		}
		omitempty := slices.Contains(strings.Split(options, ","), "omitempty")
		out = append(out, jsonField{name: name, typ: f.Type, omitempty: omitempty, depth: depth, tagged: tagged})
	}
	return out
}

var (
	jsonMarshaler = reflect.TypeFor[json.Marshaler]()
	textMarshaler = reflect.TypeFor[encoding.TextMarshaler]()
)

// marshalsItself reports whether the type chooses its own JSON, as time.Time
// does, so that its fields say nothing about it.
func marshalsItself(typ reflect.Type) bool {
	for _, t := range []reflect.Type{typ, reflect.PointerTo(typ)} {
		if t.Implements(jsonMarshaler) || t.Implements(textMarshaler) {
			return true
		}
	}
	return false
}

func jsonType(typ reflect.Type) string {
	switch typ.Kind() {
	case reflect.Bool:
		return "boolean"
	case reflect.String:
		return "string"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "integer"
	case reflect.Float32, reflect.Float64:
		return "number"
	case reflect.Struct, reflect.Map:
		return "object"
	case reflect.Slice, reflect.Array:
		if typ.Elem().Kind() == reflect.Uint8 {
			return "string"
		}
		return "array"
	default:
		// An interface or a pointer is checked as what it holds.
		return ""
	}
}

// schemaAllows reports whether the schema's type admits want. A schema without
// a type admits anything.
func schemaAllows(schema map[string]any, want string) bool {
	switch declared := schema["type"].(type) {
	case nil:
		return true
	case string:
		return declared == want
	case []any:
		return slices.Contains(declared, any(want))
	}
	return false
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
