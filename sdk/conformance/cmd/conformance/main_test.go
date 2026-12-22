package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// suite writes a suite of two scenarios that call health.live, which wants
// status ok, and returns its path.
func suite(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "scenarios.json")
	const doc = `{"format": "sous-conformance/v1", "scenarios": [
	  {"name": "live", "description": "d", "steps": [{"call": "health.live", "expect": {"result": {"status": "ok"}}}]},
	  {"name": "ready", "description": "d", "steps": [{"call": "health.live", "expect": {"result": {"status": "ready"}}}]}
	]}`
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func environment(base string, extra map[string]string) func(string) string {
	values := map[string]string{
		"SOUS_CONFORMANCE_BASE_URL": base, "SOUS_CONFORMANCE_GATEWAY_URL": base,
		"SOUS_STACK_TENANT": "acme", "SOUS_STACK_OTHER_TENANT": "globex",
		"SOUS_STACK_THROTTLED_TENANT": "throttled", "SOUS_STACK_ADMIN_TENANT": "admin",
		"SOUS_STACK_LOGIN_CREDENTIAL": "k1", "SOUS_STACK_READER_CREDENTIAL": "k2",
		"SOUS_STACK_THROTTLED_CREDENTIAL": "k3", "SOUS_STACK_ADMIN_CREDENTIAL": "k4",
	}
	for k, v := range extra {
		values[k] = v
	}
	return func(name string) string { return values[name] }
}

func TestTheCommandReportsEachScenarioAndExitsWithTheOutcome(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()
	path := suite(t)
	for _, tc := range []struct {
		name   string
		run    string
		args   []string
		code   int
		stdout string
		stderr string
	}{
		{name: "all", code: 1, stdout: "PASS live\nFAIL ready: step 1 (health.live): result.status: want \"ready\", got \"ok\"; got result {\"status\":\"ok\"}\n", stderr: "scenarios that failed: 1"},
		{name: "chosen", run: "^li", code: 0, stdout: "PASS live\n"},
		{name: "none chosen", run: "^nothing$", code: 2, stderr: "no scenario matches"},
		{name: "a bad expression", run: "(", code: 2, stderr: "SOUS_CONFORMANCE_RUN"},
		{name: "no suite", args: []string{"-suite", filepath.Join(t.TempDir(), "none.json")}, code: 2, stderr: "none.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			args := append([]string{"-suite", path, "-fixtures", "../../fixtures"}, tc.args...)
			code := run(context.Background(), args, environment(srv.URL, map[string]string{"SOUS_CONFORMANCE_RUN": tc.run}), &stdout, &stderr)
			if code != tc.code || stdout.String() != tc.stdout || !strings.Contains(stderr.String(), tc.stderr) {
				t.Errorf("exit %d, stdout %q, stderr %q; want %d, %q, %q", code, stdout.String(), stderr.String(), tc.code, tc.stdout, tc.stderr)
			}
		})
	}
}

func TestTheCommandNamesWhatTheEnvironmentLacks(t *testing.T) {
	var stdout, stderr bytes.Buffer
	getenv := environment("", map[string]string{"SOUS_STACK_READER_CREDENTIAL": ""})
	code := run(context.Background(), []string{"-suite", suite(t), "-fixtures", "../../fixtures"}, getenv, &stdout, &stderr)
	if code != 2 || stdout.Len() > 0 || !strings.Contains(stderr.String(), "SOUS_CONFORMANCE_BASE_URL") || !strings.Contains(stderr.String(), "SOUS_STACK_READER_CREDENTIAL") {
		t.Errorf("exit %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
	}
}

// The command runs the suite of the repository as it is.
func TestTheSuiteOfTheRepositoryIsValid(t *testing.T) {
	var stdout, stderr bytes.Buffer
	getenv := environment("http://127.0.0.1:1", map[string]string{"SOUS_CONFORMANCE_RUN": "^no scenario has this name$"})
	code := run(context.Background(), []string{"-suite", "../../scenarios.json", "-fixtures", "../../fixtures"}, getenv, &stdout, &stderr)
	if code != 2 || !strings.Contains(stderr.String(), "no scenario matches") {
		t.Errorf("exit %d, stderr %q: the suite did not load and pass validation", code, stderr.String())
	}
}
