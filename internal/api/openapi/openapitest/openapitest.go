// Package openapitest checks the OpenAPI document of internal/api/openapi
// against the routers and the Go types it describes. The roles call it from
// their own tests, because their routers cannot be built from outside them.
package openapitest

import (
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/sous/internal/api/openapi"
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
