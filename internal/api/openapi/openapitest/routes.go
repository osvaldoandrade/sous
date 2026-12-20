package openapitest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

// WildcardParam is the path parameter that stands for chi's trailing
// wildcard, which OpenAPI cannot express.
const WildcardParam = "path"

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
	registered, err := registeredRoutes(router)
	if err != nil {
		t.Fatalf("walk the router: %v", err)
	}
	expected, problems := expectedOperations(registered)
	documented := documentedOperations(doc, server)
	problems = append(problems, unmatched(expected, documented)...)
	problems = append(problems, section("security differs", wrongSecurity(doc, router, expected, documented))...)
	if len(problems) > 0 {
		t.Errorf("the OpenAPI document and the router of %s disagree:\n%s", server, strings.Join(problems, "\n"))
	}
}

// registeredRoutes returns the methods router registers, by the path of the
// document that each route is written as.
func registeredRoutes(router chi.Router) (map[string]map[string]bool, error) {
	registered := map[string]map[string]bool{}
	err := chi.Walk(router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		path := DocumentPath(route)
		if registered[path] == nil {
			registered[path] = map[string]bool{}
		}
		registered[path][method] = true
		return nil
	})
	return registered, err
}

// expectedOperations returns the operations, as "METHOD path", that the
// document must describe for the registered routes, and what anyMethod gets
// wrong about the routes that answer every method.
func expectedOperations(registered map[string]map[string]bool) (map[string]bool, []string) {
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
	return expected, problems
}

// documentedOperations returns the operations the document describes for
// server, by "METHOD path".
func documentedOperations(doc Document, server string) map[string]Operation {
	documented := map[string]Operation{}
	for _, o := range doc.Operations() {
		if slices.Contains(doc.Servers(o), server) {
			documented[o.String()] = o
		}
	}
	return documented
}

// unmatched lists the expected operations that the document does not
// describe, then the described ones that the router does not register.
func unmatched(expected map[string]bool, documented map[string]Operation) []string {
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
	return append(section("registered but not documented", undocumented), section("documented but not registered", unregistered)...)
}

// wrongSecurity lists the operations that both sides have and whose route
// requires the token where the document does not, or the other way around.
func wrongSecurity(doc Document, router http.Handler, expected map[string]bool, documented map[string]Operation) []string {
	var wrong []string
	for key, o := range documented {
		if !expected[key] {
			continue
		}
		requires := requiresToken(router, o.Method, o.Path)
		if requires != doc.Secured(o) {
			wrong = append(wrong, fmt.Sprintf("%s (the route requires a token: %t; the document: %t)", key, requires, doc.Secured(o)))
		}
	}
	return wrong
}

// section writes items, sorted, under title, or nothing when there are none.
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
