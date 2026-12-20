package main

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// requestLog records the requests a test server receives, with the request
// target exactly as the client sent it.
type requestLog struct {
	mu   sync.Mutex
	uris []string
	auth []string
}

func (l *requestLog) handler(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		l.uris = append(l.uris, r.RequestURI)
		l.auth = append(l.auth, r.Header.Get("Authorization"))
		l.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
}

func (l *requestLog) take() (uris, auth []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	uris, auth = l.uris, l.auth
	l.uris, l.auth = nil, nil
	return uris, auth
}

// cs http invoke sends the request to a path of the session's API URL and to
// no other host, whatever the path looks like.
func TestHTTPInvokeStaysOnTheAPIHost(t *testing.T) {
	setupConfigHome(t)
	var api, other requestLog
	apiSrv := httptest.NewServer(api.handler(`{"ok":true}`))
	defer apiSrv.Close()
	otherSrv := httptest.NewServer(other.handler(`{"other":true}`))
	defer otherSrv.Close()
	otherHost := strings.TrimPrefix(otherSrv.URL, "http://")

	tests := []struct {
		name     string
		apiURL   string
		path     string
		wantURI  string // empty when the command must refuse the path
		wantExit int
	}{
		{name: "absolute path", apiURL: apiSrv.URL, path: "/v1/x", wantURI: "/v1/x"},
		{name: "path without a leading slash", apiURL: apiSrv.URL, path: "v1/x", wantURI: "/v1/x"},
		{name: "query", apiURL: apiSrv.URL, path: "/v1/x?a=b&c=d", wantURI: "/v1/x?a=b&c=d"},
		{name: "escaped segment", apiURL: apiSrv.URL, path: "/v1/a%2Fb", wantURI: "/v1/a%2Fb"},
		{name: "API URL with a path", apiURL: apiSrv.URL + "/sous/", path: "/v1/x", wantURI: "/sous/v1/x"},
		{name: "path that reads as user information", apiURL: apiSrv.URL, path: "@other.example/x", wantURI: "/@other.example/x"},
		{name: "path that reads as user information and a host", apiURL: apiSrv.URL, path: "@" + otherHost + "/x", wantExit: 1},
		{name: "network-path reference", apiURL: apiSrv.URL, path: "//" + otherHost + "/x", wantExit: 1},
		{name: "absolute URL", apiURL: apiSrv.URL, path: otherSrv.URL + "/x", wantExit: 1},
		{name: "empty path", apiURL: apiSrv.URL, path: "", wantExit: 1},
		{name: "query without a path", apiURL: apiSrv.URL, path: "?a=b", wantExit: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := saveAuthConfig(authConfig{APIURL: tt.apiURL, Tenant: "acme-dev", Token: "tok_secret"}); err != nil {
				t.Fatal(err)
			}
			var err error
			captureStdout(t, func() { err = dispatch([]string{"http", "invoke", tt.path, "-X", http.MethodGet}) })
			apiURIs, apiAuth := api.take()
			otherURIs, _ := other.take()
			if len(otherURIs) > 0 {
				t.Fatalf("cs http invoke %q sent %v to %s", tt.path, otherURIs, otherHost)
			}
			if tt.wantURI == "" {
				if err == nil || exitCodeFor(err) != tt.wantExit {
					t.Fatalf("cs http invoke %q: exit %d, %v; want exit %d", tt.path, exitCodeFor(err), err, tt.wantExit)
				}
				if len(apiURIs) > 0 {
					t.Fatalf("cs http invoke %q sent %v", tt.path, apiURIs)
				}
				return
			}
			if err != nil {
				t.Fatalf("cs http invoke %q: %v", tt.path, err)
			}
			if len(apiURIs) != 1 || apiURIs[0] != tt.wantURI || apiAuth[0] != "Bearer tok_secret" {
				t.Fatalf("cs http invoke %q sent %v with %v, want %s", tt.path, apiURIs, apiAuth, tt.wantURI)
			}
		})
	}
}

// The names a command puts in a path of the API are escaped, each as one
// segment: a name cannot add a segment, a query or a fragment.
func TestCommandsEscapeTheNamesInThePath(t *testing.T) {
	setupConfigHome(t)
	var api requestLog
	srv := httptest.NewServer(api.handler(`{"ok":true,"status":"success"}`))
	defer srv.Close()
	if err := saveAuthConfig(authConfig{APIURL: srv.URL, Tenant: "acme dev", Token: "tok"}); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "fn")
	captureStdout(t, func() {
		if err := fnInit([]string{dir}); err != nil {
			t.Fatal(err)
		}
	})
	const tenant = "/v1/tenants/acme%20dev"
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"fn", "create", "f", "--namespace", "ns/1"}, tenant + "/namespaces/ns%2F1/functions"},
		{[]string{"fn", "draft", "upload", "f?x", "--namespace", "ns#1", "--path", dir}, tenant + "/namespaces/ns%231/functions/f%3Fx/draft"},
		{[]string{"fn", "publish", "f/x", "--draft", "d"}, tenant + "/namespaces/default/functions/f%2Fx/versions"},
		{[]string{"fn", "alias", "set", "f", "prod?x", "--version", "1"}, tenant + "/namespaces/default/functions/f/aliases/prod%3Fx"},
		{[]string{"fn", "alias", "set", "f", "a/../b", "--version", "1"}, tenant + "/namespaces/default/functions/f/aliases/a%2F..%2Fb"},
		{[]string{"fn", "invoke", "f%2e#x@prod"}, tenant + "/namespaces/default/functions/f%252e%23x:invoke"},
		{[]string{"schedule", "create", "s", "--fn", "f@prod", "--namespace", "n?s"}, tenant + "/namespaces/n%3Fs/schedules"},
		{[]string{"schedule", "delete", "s?x"}, tenant + "/namespaces/default/schedules/s%3Fx"},
		{[]string{"cadence", "worker", "create", "w", "--namespace", "n/s", "--domain", "d", "--tasklist", "t", "--worker-id", "w1", "--activity", "A=f@prod"}, tenant + "/namespaces/n%2Fs/cadence/workers"},
	}
	for _, tt := range tests {
		t.Run(strings.ReplaceAll(strings.Join(tt.args, " "), dir, "<dir>"), func(t *testing.T) {
			var err error
			captureStdout(t, func() { err = dispatch(tt.args) })
			if err != nil {
				t.Fatalf("cs %v: %v", tt.args, err)
			}
			if uris, _ := api.take(); len(uris) != 1 || uris[0] != tt.want {
				t.Fatalf("cs %v sent %v, want %s", tt.args, uris, tt.want)
			}
		})
	}
}

// A name that is empty, "." or ".." would name another route once the path is
// resolved, so the command refuses it before sending anything.
func TestCommandsRefuseDotSegments(t *testing.T) {
	setupConfigHome(t)
	var api requestLog
	srv := httptest.NewServer(api.handler(`{"ok":true}`))
	defer srv.Close()
	if err := saveAuthConfig(authConfig{APIURL: srv.URL, Tenant: "acme-dev", Token: "tok"}); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"fn", "alias", "set", "f", "..", "--version", "1"},
		{"fn", "alias", "set", "f", ".", "--version", "1"},
		{"fn", "publish", "..", "--draft", "d"},
		{"fn", "create", "f", "--namespace", ".."},
		{"fn", "create", "f", "--namespace", ""},
		{"schedule", "delete", ".."},
	} {
		var err error
		captureStdout(t, func() { err = dispatch(args) })
		if err == nil || exitCodeFor(err) != 1 {
			t.Errorf("cs %q: exit %d, %v; want a usage error", args, exitCodeFor(err), err)
		}
		if uris, _ := api.take(); len(uris) > 0 {
			t.Errorf("cs %q sent %v", args, uris)
		}
	}
}
