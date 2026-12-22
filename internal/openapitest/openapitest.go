// Package openapitest checks the OpenAPI document of api/openapi against the
// routers, the handlers and the Go types it describes. The tests of
// api/openapi and of the roles call it; the roles check their own routers,
// which cannot be built from outside them. Only tests import it.
package openapitest

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/sous/api/openapi"
)

// The servers of the document. A path is served by the servers its path item
// names, or by both when it names none.
const (
	ControlServer = "http://localhost:8080"
	GatewayServer = "http://localhost:8081"
)

// openAPIMethods are the methods a path item can describe.
var openAPIMethods = []string{"get", "put", "post", "delete", "options", "head", "patch", "trace"}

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
		loadErr = json.Unmarshal(openapi.JSON(), &loaded)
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

// Object returns raw as an object, following it when it is a reference.
func (d Document) Object(raw any) map[string]any {
	node, _ := raw.(map[string]any)
	if ref, ok := node["$ref"].(string); ok {
		target, _ := d.Resolve(ref)
		node, _ = target.(map[string]any)
	}
	return node
}

// Responses returns the responses of the operation by status, references
// followed.
func (d Document) Responses(o Operation) map[string]map[string]any {
	raw, _ := o.Op["responses"].(map[string]any)
	out := make(map[string]map[string]any, len(raw))
	for status, r := range raw {
		out[status] = d.Object(r)
	}
	return out
}

// RequestBody returns the request body of the operation, the reference
// followed, or nil when it takes none.
func (d Document) RequestBody(o Operation) map[string]any {
	if raw, ok := o.Op["requestBody"]; ok {
		return d.Object(raw)
	}
	return nil
}

// MediaSchema returns the schema that a response or a request body gives
// for a media type, as written: it may be a reference.
func MediaSchema(holder map[string]any, media string) (any, bool) {
	content, _ := holder["content"].(map[string]any)
	entry, ok := content[media].(map[string]any)
	if !ok {
		return nil, false
	}
	schema, ok := entry["schema"]
	return schema, ok
}

// Parameters returns the parameters of the operation, those of its path
// item included, references followed.
func (d Document) Parameters(o Operation) []map[string]any {
	var out []map[string]any
	for _, holder := range []map[string]any{o.Item, o.Op} {
		params, _ := holder["parameters"].([]any)
		for _, raw := range params {
			out = append(out, d.Object(raw))
		}
	}
	return out
}

// ConstStrings returns the values of the string constants of type typeName
// that the Go file at path declares, in the order of the file.
func ConstStrings(t testing.TB, path, typeName string) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, spec := range constSpecs(file, typeName) {
		for _, v := range spec.Values {
			lit, ok := v.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				t.Fatalf("%s: a constant of %s is not a string literal", path, typeName)
			}
			s, err := strconv.Unquote(lit.Value)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
	}
	return out
}

// constSpecs returns the specs of the constants of type typeName that file
// declares.
func constSpecs(file *ast.File, typeName string) []*ast.ValueSpec {
	var out []*ast.ValueSpec
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			value, _ := spec.(*ast.ValueSpec)
			if ident, ok := value.Type.(*ast.Ident); ok && ident.Name == typeName {
				out = append(out, value)
			}
		}
	}
	return out
}
