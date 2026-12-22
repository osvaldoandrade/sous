package gosdk_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/sous/sdk/conformance"
	"github.com/osvaldoandrade/sous/sdk/conformance/gosdk"
)

// The Go runner has a call for every method of the suite, and for no other.
func TestEveryMethodOfTheSuiteHasACall(t *testing.T) {
	if got, want := gosdk.Methods(), conformance.MethodNames(); !slices.Equal(got, want) {
		t.Fatalf("the Go runner makes %q, want %q", got, want)
	}
}

// fake plays the control plane, the gateway and Tikti, for the routes the
// scenarios of these tests take, and keeps what it was sent.
type fake struct {
	t   *testing.T
	srv *httptest.Server

	mu        sync.Mutex
	functions map[string]bool
	keys      []string
	invokes   int
	reads     int
}

func newFake(t *testing.T) *fake {
	t.Helper()
	f := &fake{t: t, functions: map[string]bool{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func envelope(w http.ResponseWriter, status int, code string) {
	reply(w, status, map[string]any{"error": map[string]any{"code": code, "message": strings.ToLower(code), "request_id": "req_1"}})
}

func (f *fake) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	path := r.URL.Path
	const fns = "/v1/tenants/acme/namespaces/default/functions"
	switch {
	case path == "/v1/auth/provider":
		reply(w, 200, map[string]any{"provider": "tikti", "token_url": f.srv.URL + "/token", "issuer": f.srv.URL, "audience": "sous"})
	case path == "/token":
		_ = r.ParseForm()
		reply(w, 200, map[string]any{"access_token": "token-of-" + r.PostForm.Get("client_secret"), "expires_in": 600})
	case path == "/v1/auth/whoami":
		reply(w, 200, map[string]any{"sub": "apikey:" + strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer token-of-"), "tenant": "acme", "roles": []string{}, "expires_at": 1})
	case path == "/v1/info":
		reply(w, 200, map[string]any{"api_version": "v1", "limits": map[string]any{"max_bundle_bytes": 10}})
	case path == fns && r.Method == http.MethodPost:
		var req struct{ Name string }
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.keys = append(f.keys, r.Header.Get("Idempotency-Key"))
		f.functions[req.Name] = true
		reply(w, 201, map[string]any{"tenant": "acme", "namespace": "default", "name": req.Name, "runtime": "cs-js", "created_at_ms": 1700000000000})
	case strings.HasPrefix(path, fns+"/") && strings.HasSuffix(path, "/draft"):
		var req struct{ Files map[string]string }
		_ = json.NewDecoder(r.Body).Decode(&req)
		size := 0
		var names []string
		for name, b64 := range req.Files {
			data, _ := base64.StdEncoding.DecodeString(b64)
			size += len(data)
			names = append(names, name)
		}
		slices.Sort(names)
		// The limit of info.get holds for the files the generator fills.
		if _, filled := req.Files["a.js"]; filled && size > 10 {
			envelope(w, 413, "CS_BUNDLE_TOO_LARGE")
			return
		}
		reply(w, 200, map[string]any{"draft_id": "drf_" + strings.Join(names, "+"), "size_bytes": size})
	case strings.HasSuffix(path, ":invoke"):
		f.invokes++
		w.Header().Set("Retry-After", "1")
		envelope(w, 429, "CS_RATE_LIMITED")
	case strings.HasPrefix(path, fns+"/"):
		name := strings.TrimPrefix(path, fns+"/")
		switch {
		case !f.functions[name]:
			envelope(w, 404, "CS_NOT_FOUND")
		case r.Method == http.MethodDelete:
			delete(f.functions, name)
			w.WriteHeader(http.StatusNoContent)
		default:
			reply(w, 200, map[string]any{"function": map[string]any{"name": name}, "aliases": []any{}, "latest_version": nil})
		}
	case path == "/v1/tenants/acme/activations/act-1":
		// The activation is on record from the third read.
		f.reads++
		if f.reads < 3 {
			envelope(w, 404, "CS_NOT_FOUND")
			return
		}
		reply(w, 200, map[string]any{"activation_id": "act-1", "status": "success"})
	case path == "/v1/tenants/acme/activations/act-1/logs" && r.URL.Query().Get("format") == "ndjson":
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = io.WriteString(w, `{"offset":0,"line":"[info] \"one\""}`+"\n"+`{"offset":1,"line":"[info] \"two\""}`+"\n"+`{"eof":true,"next_cursor":"","truncated":false}`+"\n")
	case path == "/v1/tenants/acme/activations/act-1/logs":
		reply(w, 200, map[string]any{"chunks": []string{`[info] "one"`}, "cursor": "1", "next_cursor": "1", "truncated": false})
	case strings.HasPrefix(path, "/v1/web/acme/default/echo/live"):
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("X-Echo-Path", path)
		w.Header().Add("X-Echo-Twice", "a")
		w.Header().Add("X-Echo-Twice", "b")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	case strings.HasPrefix(path, "/v1/web/"):
		envelope(w, 404, "CS_NOT_FOUND")
	default:
		f.t.Errorf("the fake has no route for %s %s", r.Method, r.URL)
		envelope(w, 500, "CS_INTERNAL")
	}
}

// env is the environment of a runner against the fake.
func (f *fake) env() func(string) string {
	values := map[string]string{
		gosdk.EnvBaseURL: f.srv.URL, gosdk.EnvGatewayURL: f.srv.URL,
		"SOUS_STACK_TENANT": "acme", "SOUS_STACK_OTHER_TENANT": "globex",
		"SOUS_STACK_THROTTLED_TENANT": "throttled", "SOUS_STACK_ADMIN_TENANT": "admin",
		"SOUS_STACK_LOGIN_CREDENTIAL": "key-default", "SOUS_STACK_READER_CREDENTIAL": "key-reader",
		"SOUS_STACK_THROTTLED_CREDENTIAL": "key-throttled", "SOUS_STACK_ADMIN_CREDENTIAL": "key-admin",
	}
	return func(name string) string { return values[name] }
}

// run runs a suite written as scenarios.json is, against the fake, and
// returns the lines it printed.
func (f *fake) run(t *testing.T, suite string) []string {
	t.Helper()
	var s conformance.Suite
	if err := json.Unmarshal([]byte(suite), &s); err != nil {
		t.Fatal(err)
	}
	s.Format = conformance.Format
	if problems := s.Validate(func(name string) bool { return name == "hello" }); len(problems) > 0 {
		t.Fatalf("the suite of the test is not valid: %q", problems)
	}
	clients, env, err := gosdk.FromEnv(f.env())
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	r := &conformance.Runner{Dispatcher: gosdk.NewDispatcher(clients), Env: env, Fixtures: "../fixtures", Out: &out, Token: func() string { return "r1" }}
	if _, err := r.Run(context.Background(), s, nil); err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(out.String()), "\n")
}

// A scenario runs through the Go client: the token of the principal's API
// key, templates and saved values, generators, the typed error of the
// client, a retry the client must not make, eventually, the lines of a log,
// the gateway's answer, and a cleanup that meets a 404.
func TestAScenarioRunsThroughTheGoClient(t *testing.T) {
	f := newFake(t)
	lines := f.run(t, `{"scenarios": [{
	  "name": "through-the-client", "description": "d",
	  "vars": {"fn": "fn-${run}"},
	  "steps": [
	    {"call": "auth.whoami", "as": "admin", "expect": {"result": {"sub": "apikey:key-admin"}}},
	    {"call": "info.get", "save": {"max": "limits.max_bundle_bytes"}},
	    {"call": "functions.create", "args": {"body": {"name": "${fn}"}, "idempotency_key": "key-${run}-1"},
	     "expect": {"result": {"name": "fn-r1", "created_at_ms": {"$type": "integer", "$gte": 1}}}},
	    {"call": "functions.get", "args": {"function": "${fn}"}, "expect": {"result": {"function": {"name": "${fn}"}, "latest_version": null}}},
	    {"call": "functions.uploadDraft", "args": {"function": "${fn}", "body": {"files": {"a.js": {"$base64_fill": {"bytes": "${max}", "plus": 0}}}}},
	     "expect": {"result": {"size_bytes": 10}}},
	    {"call": "functions.uploadDraft", "args": {"function": "${fn}", "body": {"files": {"a.js": {"$base64_fill": {"bytes": "${max}", "plus": 1}}}}},
	     "expect": {"error": {"status": 413, "code": "CS_BUNDLE_TOO_LARGE", "retry_after": "absent"}}},
	    {"call": "functions.uploadDraft", "args": {"function": "${fn}", "body": {"files": {"$fixture_files": "hello"}}},
	     "expect": {"result": {"draft_id": "drf_function.js+manifest.json"}}},
	    {"call": "invocations.sync", "args": {"function": "${fn}", "body": {"ref": {"alias": "live"}, "event": {}}},
	     "expect": {"error": {"status": 429, "code": "CS_RATE_LIMITED", "retry_after": "present"}}},
	    {"call": "activations.get", "args": {"activation_id": "act-1"}, "eventually": {"timeout_ms": 5000, "interval_ms": 1},
	     "expect": {"result": {"status": "success"}}},
	    {"call": "logs.list", "args": {"activation_id": "act-1"}, "expect": {"result": [{"$contains": "one"}, {"$contains": "two"}]}},
	    {"call": "logs.listPage", "args": {"activation_id": "act-1", "query": {"limit": 1}},
	     "expect": {"result": {"chunks": [{"$contains": "one"}], "next_cursor": "1"}}},
	    {"call": "logs.follow", "args": {"activation_id": "act-1"}, "expect": {"result": [{"offset": 0}, {"offset": 1, "line": {"$contains": "two"}}]}},
	    {"call": "invocations.http", "args": {"function": "echo", "ref": "live", "method": "POST", "subpath": "a/b", "body": "ping"},
	     "expect": {"result": {"status": 201, "headers": {"x-echo-path": "/v1/web/acme/default/echo/live/a/b", "x-echo-twice": "a, b"}, "body": "ping"}}},
	    {"call": "invocations.http", "args": {"function": "echo", "ref": "nowhere", "method": "GET"},
	     "expect": {"error": {"status": 404, "code": "CS_NOT_FOUND"}}},
	    {"call": "functions.delete", "args": {"function": "${fn}"}}
	  ],
	  "cleanup": [{"call": "functions.delete", "args": {"function": "${fn}"}}]
	}]}`)
	if !slices.Equal(lines, []string{"PASS through-the-client"}) {
		t.Fatalf("the runner printed %q", lines)
	}
	if !slices.Equal(f.keys, []string{"key-r1-1"}) {
		t.Errorf("the create carried the Idempotency-Keys %q", f.keys)
	}
	if f.invokes != 1 {
		t.Errorf("the client sent a POST without Idempotency-Key %d times after a 429", f.invokes)
	}
	if f.reads != 3 {
		t.Errorf("eventually read the activation %d times, want 3", f.reads)
	}
}

// A failure names the scenario, the step and what it got, on one line.
func TestAFailureSaysWhy(t *testing.T) {
	f := newFake(t)
	lines := f.run(t, `{"scenarios": [{
	  "name": "missing", "description": "d",
	  "steps": [{"call": "functions.get", "name": "read it", "args": {"function": "nope"}, "expect": {"result": {"function": {"name": "nope"}}}}]
	}]}`)
	want := "FAIL missing: step 1 (functions.get, read it): want a result, got error 404 CS_NOT_FOUND: cs_not_found"
	if len(lines) != 1 || lines[0] != want {
		t.Fatalf("the runner printed %q, want %q", lines, want)
	}
}

// The environment gives a client to each principal, with the tenant and the
// API key of its own, and names every variable it lacks.
func TestTheEnvironment(t *testing.T) {
	f := newFake(t)
	clients, env, err := gosdk.FromEnv(f.env())
	if err != nil {
		t.Fatal(err)
	}
	for name, tenant := range map[string]string{"default": "acme", "reader": "acme", "throttled": "throttled", "admin": "admin"} {
		c := clients[name]
		if c == nil || c.Tenant() != tenant || c.BaseURL() != f.srv.URL {
			t.Errorf("the client of %s is %v", name, c)
			continue
		}
		who, err := c.Auth.Whoami(context.Background())
		if err != nil || who.Sub != "apikey:key-"+name {
			t.Errorf("the client of %s is %v, %v", name, who, err)
		}
	}
	if env["admin_tenant"] != "admin" || env["other_tenant"] != "globex" || len(env) != len(conformance.EnvKeys) {
		t.Errorf("env = %v", env)
	}
	_, _, err = gosdk.FromEnv(func(name string) string {
		if name == "SOUS_STACK_ADMIN_CREDENTIAL" || name == gosdk.EnvGatewayURL {
			return ""
		}
		return f.env()(name)
	})
	if err == nil || !strings.Contains(err.Error(), "SOUS_CONFORMANCE_GATEWAY_URL, SOUS_STACK_ADMIN_CREDENTIAL") {
		t.Errorf("a missing variable: %v", err)
	}
}
