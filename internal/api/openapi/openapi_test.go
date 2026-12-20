package openapi_test

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/api/openapi"
	"github.com/osvaldoandrade/sous/internal/api/openapi/openapitest"
	"github.com/osvaldoandrade/sous/internal/audit"
	"github.com/osvaldoandrade/sous/internal/cadence/determinism"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// mirrors maps each schema that describes a Go type to that type. Schemas
// built from the keys of a map[string]any in a handler are not listed; the
// types the roles keep to themselves are checked in their own tests.
var mirrors = map[string]reflect.Type{
	"ErrorEnvelope":              reflect.TypeFor[httpx.ErrorEnvelope](),
	"DeterminismViolation":       reflect.TypeFor[determinism.Violation](),
	"LoginInfo":                  reflect.TypeFor[api.LoginInfo](),
	"Whoami":                     reflect.TypeFor[api.Whoami](),
	"CreateFunctionRequest":      reflect.TypeFor[api.CreateFunctionRequest](),
	"FunctionRecord":             reflect.TypeFor[domain.Function](),
	"UploadDraftRequest":         reflect.TypeFor[api.UploadDraftRequest](),
	"PublishVersionRequest":      reflect.TypeFor[api.PublishVersionRequest](),
	"VersionConfig":              reflect.TypeFor[domain.VersionConfig](),
	"VersionAuthz":               reflect.TypeFor[domain.VersionAuthz](),
	"VersionRecord":              reflect.TypeFor[domain.Version](),
	"BundleSignature":            reflect.TypeFor[domain.BundleSignature](),
	"SetAliasRequest":            reflect.TypeFor[api.SetAliasRequest](),
	"AliasRecord":                reflect.TypeFor[domain.Alias](),
	"InvokeAPIRequest":           reflect.TypeFor[api.InvokeAPIRequest](),
	"FunctionResponse":           reflect.TypeFor[domain.FunctionResponse](),
	"InvocationError":            reflect.TypeFor[domain.InvocationError](),
	"ActivationRecord":           reflect.TypeFor[domain.Activation](),
	"FunctionRef":                reflect.TypeFor[domain.Ref](),
	"Trigger":                    reflect.TypeFor[domain.Trigger](),
	"SamplingPolicy":             reflect.TypeFor[domain.SamplingPolicy](),
	"ScheduleRef":                reflect.TypeFor[domain.Ref](),
	"CreateScheduleRequest":      reflect.TypeFor[api.CreateScheduleRequest](),
	"ScheduleRecord":             reflect.TypeFor[domain.Schedule](),
	"WorkerBindingRef":           reflect.TypeFor[domain.Ref](),
	"CreateWorkerBindingRequest": reflect.TypeFor[api.CreateWorkerBindingRequest](),
	"WorkerBinding":              reflect.TypeFor[domain.WorkerBinding](),
	"CreateSubscriptionRequest":  reflect.TypeFor[api.CreateSubscriptionRequest](),
	"SubscriptionBinding":        reflect.TypeFor[domain.Subscription](),
	"EgressPolicy":               reflect.TypeFor[domain.EgressPolicy](),
	"TenantSigningKey":           reflect.TypeFor[domain.SigningKey](),
	"AuditEvent":                 reflect.TypeFor[audit.Event](),
}

func TestSchemasMirrorTheGoTypes(t *testing.T) {
	for _, name := range sortedNames(mirrors) {
		t.Run(name, func(t *testing.T) {
			openapitest.CheckSchema(t, name, mirrors[name])
		})
	}
}

func TestTheYAMLParses(t *testing.T) {
	// Decoding into a map makes yaml.v3 refuse a key that appears twice in
	// one mapping, which the JSON conversion would let through.
	var doc map[string]any
	if err := yaml.Unmarshal(openapi.YAML(), &doc); err != nil {
		t.Fatalf("the YAML does not parse: %v", err)
	}
}

func TestTheDocumentIsOpenAPI31ForV1(t *testing.T) {
	doc := openapitest.Load(t)
	if doc["openapi"] != "3.1.0" {
		t.Errorf("openapi is %v, want 3.1.0", doc["openapi"])
	}
	info, _ := doc["info"].(map[string]any)
	if info["version"] != "v1" {
		t.Errorf("info.version is %v, want v1", info["version"])
	}
	if description, _ := info["description"].(string); !strings.Contains(description, "internal/api/openapi/openapi.yaml") {
		t.Error("info.description does not name the source of the document")
	}
	var urls []string
	for _, s := range doc["servers"].([]any) {
		urls = append(urls, s.(map[string]any)["url"].(string))
	}
	if want := []string{openapitest.ControlServer, openapitest.GatewayServer}; !slices.Equal(urls, want) {
		t.Errorf("servers are %v, want %v", urls, want)
	}
	for _, o := range doc.Operations() {
		servers := doc.Servers(o)
		if len(servers) == 0 {
			t.Errorf("%s has no server", o)
		}
		for _, s := range servers {
			if !slices.Contains(urls, s) {
				t.Errorf("%s names the server %s, which the document does not list", o, s)
			}
		}
	}
}

func TestEveryReferenceResolves(t *testing.T) {
	doc := openapitest.Load(t)
	var walk func(where string, node any)
	walk = func(where string, node any) {
		switch v := node.(type) {
		case map[string]any:
			if ref, ok := v["$ref"].(string); ok {
				if _, ok := doc.Resolve(ref); !ok {
					t.Errorf("%s: %s does not resolve", where, ref)
				}
			}
			for k, child := range v {
				walk(where+"/"+k, child)
			}
		case []any:
			for i, child := range v {
				walk(where+"/"+strconv.Itoa(i), child)
			}
		}
	}
	walk("#", map[string]any(doc))
}

func TestEveryOperationIsComplete(t *testing.T) {
	doc := openapitest.Load(t)
	tags := map[string]bool{}
	for _, tag := range doc["tags"].([]any) {
		tags[tag.(map[string]any)["name"].(string)] = true
	}
	ids := map[string]string{}
	for _, o := range doc.Operations() {
		id, _ := o.Op["operationId"].(string)
		switch {
		case id == "":
			t.Errorf("%s has no operationId", o)
		case ids[id] != "":
			t.Errorf("%s and %s share the operationId %s", ids[id], o, id)
		default:
			ids[id] = o.String()
		}
		if summary, _ := o.Op["summary"].(string); summary == "" {
			t.Errorf("%s has no summary", o)
		}
		opTags, _ := o.Op["tags"].([]any)
		if len(opTags) == 0 {
			t.Errorf("%s has no tag", o)
		}
		for _, tag := range opTags {
			if !tags[tag.(string)] {
				t.Errorf("%s has the tag %v, which the document does not list", o, tag)
			}
		}
		responses, _ := o.Op["responses"].(map[string]any)
		succeeds := false
		for code := range responses {
			succeeds = succeeds || code == "default" || strings.HasPrefix(code, "2")
		}
		if !succeeds {
			t.Errorf("%s has no success response", o)
		}
		if doc.Secured(o) && responses["401"] == nil {
			t.Errorf("%s requires a token but does not document 401", o)
		}
		checkErrorResponses(t, doc, o, responses)
		checkPathParameters(t, doc, o)
	}
}

// checkErrorResponses requires every error response to use the error
// envelope, or its extension for a nondeterministic workflow.
func checkErrorResponses(t *testing.T, doc openapitest.Document, o openapitest.Operation, responses map[string]any) {
	t.Helper()
	envelopes := []string{"#/components/schemas/ErrorEnvelope", "#/components/schemas/WorkflowNonDeterministicError"}
	for code, raw := range responses {
		if code == "default" || code < "400" {
			continue
		}
		response := resolve(doc, raw)
		content, _ := response["content"].(map[string]any)
		media, _ := content["application/json"].(map[string]any)
		schema, _ := media["schema"].(map[string]any)
		if ref, _ := schema["$ref"].(string); !slices.Contains(envelopes, ref) {
			t.Errorf("%s answers %s with %v, not the error envelope", o, code, schema)
		}
	}
}

var templateParam = regexp.MustCompile(`\{([^{}]+)\}`)

// checkPathParameters requires the parameters in the path template and the
// path parameters declared for the operation to be the same, all required.
func checkPathParameters(t *testing.T, doc openapitest.Document, o openapitest.Operation) {
	t.Helper()
	var inTemplate []string
	for _, m := range templateParam.FindAllStringSubmatch(o.Path, -1) {
		inTemplate = append(inTemplate, m[1])
	}
	declared := map[string]bool{}
	for _, holder := range []map[string]any{o.Item, o.Op} {
		params, _ := holder["parameters"].([]any)
		for _, raw := range params {
			p := resolve(doc, raw)
			if p["in"] != "path" {
				continue
			}
			name, _ := p["name"].(string)
			declared[name] = true
			if p["required"] != true {
				t.Errorf("%s: the path parameter %s is not required", o, name)
			}
		}
	}
	for _, name := range inTemplate {
		if !declared[name] {
			t.Errorf("%s: {%s} is not declared as a path parameter", o, name)
		}
		delete(declared, name)
	}
	for name := range declared {
		t.Errorf("%s: the path parameter %s is not in the path", o, name)
	}
}

func resolve(doc openapitest.Document, raw any) map[string]any {
	node, _ := raw.(map[string]any)
	if ref, ok := node["$ref"].(string); ok {
		target, _ := doc.Resolve(ref)
		node, _ = target.(map[string]any)
	}
	return node
}

// The codes of the document are the codes of internal/errors, which a test
// can only read from the source.
func TestErrorCodesAreTheCodesOfTheCode(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "../../errors/errors.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var inCode []string
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			value := spec.(*ast.ValueSpec)
			if ident, ok := value.Type.(*ast.Ident); !ok || ident.Name != "Code" {
				continue
			}
			for _, v := range value.Values {
				code, err := strconv.Unquote(v.(*ast.BasicLit).Value)
				if err != nil {
					t.Fatal(err)
				}
				inCode = append(inCode, code)
			}
		}
	}
	doc := openapitest.Load(t)
	schema, _ := doc.Resolve("#/components/schemas/ErrorCode")
	var inDocument []string
	for _, v := range schema.(map[string]any)["enum"].([]any) {
		inDocument = append(inDocument, v.(string))
	}
	if len(inCode) == 0 {
		t.Fatal("found no codes in internal/errors/errors.go")
	}
	if missing := minus(inCode, inDocument); len(missing) > 0 {
		t.Errorf("ErrorCode does not list %v, which internal/errors defines", missing)
	}
	if extra := minus(inDocument, inCode); len(extra) > 0 {
		t.Errorf("ErrorCode lists %v, which internal/errors does not define", extra)
	}
}

// minus returns the strings of a that b does not hold, sorted.
func minus(a, b []string) []string {
	var out []string
	for _, s := range a {
		if !slices.Contains(b, s) {
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func TestTheHandlerServesTheDocument(t *testing.T) {
	h := openapi.Handler()
	for _, c := range []struct {
		path, contentType string
		parse             func([]byte, any) error
	}{
		{openapi.JSONPath, "application/json", json.Unmarshal},
		{openapi.YAMLPath, "application/yaml", yaml.Unmarshal},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, c.path, nil))
		if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != c.contentType {
			t.Fatalf("GET %s: %d %q", c.path, rec.Code, rec.Header().Get("Content-Type"))
		}
		var doc map[string]any
		if err := c.parse(rec.Body.Bytes(), &doc); err != nil || doc["openapi"] != "3.1.0" {
			t.Fatalf("GET %s: the body does not parse as the document: %v", c.path, err)
		}
	}
	// The JSON keeps the order of the YAML, so it reads the same.
	body, err := openapi.JSON()
	if err != nil || !strings.HasPrefix(string(body), "{\n  \"openapi\": \"3.1.0\",\n  \"info\"") {
		t.Errorf("the JSON does not start as the YAML does: %v %.40q", err, body)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, openapi.JSONPath, nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST %s: %d", openapi.JSONPath, rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/openapi.xml", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("GET /v1/openapi.xml: %d", rec.Code)
	}
}

func sortedNames(m map[string]reflect.Type) []string {
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
