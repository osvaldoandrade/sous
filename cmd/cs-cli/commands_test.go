package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/runtime/types"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// Every command parses its flags before it does anything else: that is how
// `cs help` and the documentation check learn its flags without running it.
func TestEveryCommandDescribesItsFlags(t *testing.T) {
	setupConfigHome(t)
	for _, c := range allCommands() {
		f := describe(c)
		if f == nil {
			t.Errorf("cs %s did something before it parsed its flags", c.path)
			continue
		}
		if f.path != c.path {
			t.Errorf("cs %s names its flags %q", c.path, f.path)
		}
		if f.Lookup("output") == nil || f.Lookup("o") == nil {
			t.Errorf("cs %s has no -o/--output", c.path)
		}
		if c.summary == "" || !strings.HasSuffix(c.summary, ".") {
			t.Errorf("cs %s: summary %q", c.path, c.summary)
		}
	}
}

func TestEveryCommandShowsItsHelp(t *testing.T) {
	setupConfigHome(t)
	for _, c := range allCommands() {
		var err error
		out := captureStdout(t, func() { err = dispatch(append(strings.Fields(c.path), "--help")) })
		if !errors.Is(err, errHelp) {
			t.Errorf("cs %s --help: %v", c.path, err)
		}
		if !strings.HasPrefix(out, "Usage: cs "+c.path) || !strings.Contains(out, "-o, --output") {
			t.Errorf("cs %s --help printed:\n%s", c.path, out)
		}
		again := captureStdout(t, func() { err = dispatch(append([]string{"help"}, strings.Fields(c.path)...)) })
		if err != nil || again != out {
			t.Errorf("cs help %s: %v\n%s\nwant\n%s", c.path, err, again, out)
		}
	}
}

func TestDispatch(t *testing.T) {
	setupConfigHome(t)
	cases := []struct {
		args    []string
		wantErr string
		wantOut string
	}{
		{nil, "a command is required", "Commands:"},
		{[]string{"--help"}, "", "Commands:"},
		{[]string{"-h"}, "", "Commands:"},
		{[]string{"help"}, "", "Commands:"},
		{[]string{"nope"}, "unknown command: nope", ""},
		{[]string{"fn"}, "fn subcommand required", "fn draft upload"},
		{[]string{"fn", "--help"}, "", "fn alias set"},
		{[]string{"fn", "draft"}, "fn draft subcommand required", "fn draft upload"},
		{[]string{"fn", "draft", "x"}, "unknown fn draft subcommand: x", ""},
		{[]string{"cadence", "worker", "--help"}, "", "cadence worker create"},
		{[]string{"help", "fn"}, "", "fn publish"},
		{[]string{"help", "fn", "nope"}, "unknown command: fn nope", ""},
		{[]string{"--version"}, "", "cs "},
		{[]string{"version"}, "", "cs "},
		{[]string{"fn", "publish", "--nope"}, "flag provided but not defined: -nope\nrun: cs fn publish --help", ""},
		{[]string{"version", "-o", "yaml"}, `invalid --output "yaml"`, ""},
		{[]string{"-o", "json", "version"}, "", `"version": "`},
		{[]string{"--output=json", "version"}, "", `"version": "`},
		{[]string{"-o"}, "a command is required", "Commands:"},
		{[]string{"help", "fn", "-o", "json"}, "", `"command": "fn publish"`},
		{[]string{"fn", "test", "examples/hello"}, "cs fn test takes the directory with --path", ""},
		{[]string{"version", "extra"}, "usage: cs version", ""},
		{[]string{"doctor", "extra"}, "usage: cs doctor", ""},
		{[]string{"fn", "logs", "extra", "--activation", "a"}, "usage: cs fn logs", ""},
	}
	for _, tc := range cases {
		var err error
		out := captureStdout(t, func() { err = dispatch(tc.args) })
		switch {
		case tc.wantErr == "" && err != nil:
			t.Errorf("cs %v: %v", tc.args, err)
		case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
			t.Errorf("cs %v: error %v, want %q", tc.args, err, tc.wantErr)
		case tc.wantErr != "" && exitCodeFor(err) != 1:
			t.Errorf("cs %v: exit code %d", tc.args, exitCodeFor(err))
		}
		if !strings.Contains(out, tc.wantOut) {
			t.Errorf("cs %v printed %q, want %q in it", tc.args, out, tc.wantOut)
		}
	}
}

func decodeJSON(t *testing.T, what, out string, v any) {
	t.Helper()
	if err := json.Unmarshal([]byte(out), v); err != nil {
		t.Fatalf("%s -o json printed what is not JSON: %v\n%s", what, err, out)
	}
}

func TestHelpAsJSONListsEveryCommandAndItsFlags(t *testing.T) {
	setupConfigHome(t)
	var err error
	out := captureStdout(t, func() { err = dispatch([]string{"help", "-o", "json"}) })
	if err != nil {
		t.Fatal(err)
	}
	var got []commandInfo
	decodeJSON(t, "cs help", out, &got)
	if len(got) != len(allCommands()) {
		t.Fatalf("%d commands, want %d", len(got), len(allCommands()))
	}
	for _, c := range got {
		if c.Command == "fn publish" {
			names := map[string]bool{}
			for _, f := range c.Flags {
				names[f.Name] = true
			}
			if !names["draft"] || !names["alias"] || !names["output"] || names["o"] {
				t.Fatalf("fn publish flags: %+v", c.Flags)
			}
			return
		}
	}
	t.Fatal("fn publish is missing")
}

// Every command answers with JSON when asked for it.
func TestEveryCommandAnswersInJSON(t *testing.T) {
	setupConfigHome(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/auth/whoami":
			_, _ = w.Write([]byte(`{"sub":"dev","tenant":"acme-dev","roles":["admin"]}`))
		case r.URL.Path == "/text":
			_, _ = w.Write([]byte("plain words"))
		case strings.HasSuffix(r.URL.Path, "/logs"):
			_, _ = w.Write([]byte(`{"chunks":["{\"level\":\"info\",\"message\":\"hi\"}"],"cursor":"1"}`))
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()
	if err := saveAuthConfig(authConfig{APIURL: srv.URL, Tenant: "acme-dev", Token: "tok"}); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "hello")
	commands := [][]string{
		{"fn", "init", dir},
		{"fn", "init", "--list"},
		{"fn", "test", "--path", dir},
		{"fn", "create", "hello"},
		{"fn", "draft", "upload", "hello", "--path", dir},
		{"fn", "publish", "hello", "--draft", "drf_1"},
		{"fn", "alias", "set", "hello", "prod", "--version", "1"},
		{"fn", "invoke", "hello@prod"},
		{"fn", "logs", "--activation", "act_1"},
		{"http", "invoke", "/v1/x"},
		{"http", "invoke", "/text", "-X", "GET"},
		{"schedule", "create", "tick", "--fn", "hello@prod"},
		{"schedule", "delete", "tick"},
		{"cadence", "worker", "create", "w", "--domain", "d", "--tasklist", "t", "--worker-id", "w1", "--activity", "A=hello@prod"},
		{"auth", "whoami"},
		{"auth", "token"},
		{"version"},
		{"help"},
		{"help", "fn", "invoke"},
		{"auth", "logout"},
	}
	covered := map[string]bool{}
	for _, args := range commands {
		c, _, _ := lookup(args)
		covered[c.path] = true
		var err error
		out := captureStdout(t, func() {
			authStdout = os.Stdout
			logsStdout = os.Stdout
			err = dispatch(append(args, "-o", "json"))
		})
		authStdout, logsStdout = os.Stdout, os.Stdout
		if err != nil {
			t.Errorf("cs %v -o json: %v", args, err)
			continue
		}
		// fn logs prints one JSON object a line.
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			if c.path != "fn logs" {
				line = out
			}
			var v any
			if err := json.Unmarshal([]byte(line), &v); err != nil {
				t.Errorf("cs %v -o json printed what is not JSON: %v\n%s", args, err, out)
			}
			if c.path != "fn logs" {
				break
			}
		}
	}
	// auth login and doctor need a whole installation; their JSON is
	// covered by their own tests.
	for _, c := range allCommands() {
		if !covered[c.path] && c.path != "auth login" && c.path != "doctor" {
			t.Errorf("cs %s is not covered", c.path)
		}
	}
}

func TestLogsRefusesTwoFormats(t *testing.T) {
	if _, err := parseLogsArgs([]string{"--activation", "a", "--format", "compact", "-o", "json"}); err == nil {
		t.Fatal("--format compact with -o json was accepted")
	}
	opts, err := parseLogsArgs([]string{"--activation", "a", "-o", "json"})
	if err != nil || opts.format != "json" {
		t.Fatalf("got %+v, %v", opts, err)
	}
}

func writeFunction(t *testing.T, runtimeName, entry string, code []byte) string {
	t.Helper()
	dir := t.TempDir()
	manifest := map[string]any{
		"name": "fn", "schema": "cs.function.script.v1", "runtime": runtimeName, "entry": entry, "handler": "default",
		"limits": map[string]any{"timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 1},
		"capabilities": map[string]any{
			"kv":    map[string]any{"prefixes": []string{"x:"}, "ops": []string{"get"}},
			"codeq": map[string]any{"publishTopics": []string{}},
			"http":  map[string]any{"allowHosts": []string{}, "timeoutMs": 1000},
		},
	}
	mustWriteJSON(t, filepath.Join(dir, "manifest.json"), manifest)
	if err := os.WriteFile(filepath.Join(dir, entry), code, 0o644); err != nil {
		t.Fatal(err)
	}
	// Files that are not the function stay out of its bundle.
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("notes"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// The CLI publishes functions of every runtime, not only cs-js ones.
func TestFunctionsOfEveryRuntimeAreUploaded(t *testing.T) {
	setupConfigHome(t)
	var created, uploaded map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/functions"):
			_ = json.Unmarshal(raw, &created)
		case strings.HasSuffix(r.URL.Path, "/draft"):
			_ = json.Unmarshal(raw, &uploaded)
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	if err := saveAuthConfig(authConfig{APIURL: srv.URL, Tenant: "acme-dev", Token: "tok"}); err != nil {
		t.Fatal(err)
	}
	cases := []struct{ runtime, entry string }{
		{"cs-js", "function.js"},
		{"cs-python", "function.py"},
		{"cs-wasm", "module.wasm"},
	}
	for _, tc := range cases {
		dir := writeFunction(t, tc.runtime, tc.entry, []byte("code of "+tc.runtime))
		captureStdout(t, func() {
			if err := fnCreate([]string{"f", "--runtime", tc.runtime}); err != nil {
				t.Fatal(err)
			}
			if err := fnDraftUpload([]string{"f", "--path", dir}); err != nil {
				t.Fatal(err)
			}
		})
		if created["runtime"] != tc.runtime || created["entry"] != tc.entry {
			t.Errorf("%s: created %v", tc.runtime, created)
		}
		files, _ := uploaded["files"].(map[string]any)
		if len(files) != 2 || files["manifest.json"] == nil {
			t.Errorf("%s: uploaded %v", tc.runtime, files)
		}
		got, _ := base64.StdEncoding.DecodeString(files[tc.entry].(string))
		if string(got) != "code of "+tc.runtime {
			t.Errorf("%s: uploaded %q as %s", tc.runtime, got, tc.entry)
		}
	}
	if err := fnCreate([]string{"f", "--runtime", "cs-ruby"}); err == nil || exitCodeFor(err) != 1 {
		t.Fatalf("an unknown runtime: %v", err)
	}
	if err := fnDraftUpload([]string{"f", "--path", t.TempDir()}); err == nil || !strings.Contains(err.Error(), "no manifest.json") {
		t.Fatalf("a directory without a manifest: %v", err)
	}
	dir := writeFunction(t, "cs-python", "function.py", []byte("x"))
	_ = os.Remove(filepath.Join(dir, "function.py"))
	if err := fnDraftUpload([]string{"f", "--path", dir}); err == nil || !strings.Contains(err.Error(), "no function.py") {
		t.Fatalf("a python function without function.py: %v", err)
	}
}

func TestFnTestRunsEveryRuntime(t *testing.T) {
	wasmDir := writeFunction(t, "cs-wasm", "module.wasm", wasmmod.Module{Handle: wasmmod.ReturnEmpty}.Build())
	var err error
	out := captureStdout(t, func() { err = fnTest([]string{"--path", wasmDir}) })
	if err != nil || !strings.Contains(out, `"Status": "success"`) {
		t.Fatalf("cs-wasm: %v\n%s", err, out)
	}

	if _, lookErr := exec.LookPath("python3"); lookErr != nil {
		t.Skip("python3 is not installed")
	}
	pyDir := writeFunction(t, "cs-python", "function.py", []byte(
		"import json, sys\nreq = json.load(sys.stdin)\nprint(json.dumps({'statusCode': 200, 'body': 'got ' + req['event']['k']}))\n"))
	event := filepath.Join(t.TempDir(), "event.json")
	if err := os.WriteFile(event, []byte(`{"k":"v"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	out = captureStdout(t, func() { err = fnTest([]string{"--path", pyDir, "--event", event}) })
	if err != nil || !strings.Contains(out, `"body": "got v"`) {
		t.Fatalf("cs-python: %v\n%s", err, out)
	}
}

// A body that is JSON is embedded as JSON; any other body as a string.
func TestHTTPInvokeAnswersWithItsBody(t *testing.T) {
	setupConfigHome(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/text" {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte("plain words"))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	if err := saveAuthConfig(authConfig{APIURL: srv.URL, Tenant: "acme-dev", Token: "tok"}); err != nil {
		t.Fatal(err)
	}
	var answer struct {
		Status int `json:"status"`
		Body   any `json:"body"`
	}
	out := captureStdout(t, func() {
		if err := httpInvoke([]string{"/v1/x", "-o", "json"}); err != nil {
			t.Fatal(err)
		}
	})
	decodeJSON(t, "cs http invoke", out, &answer)
	if body, ok := answer.Body.(map[string]any); answer.Status != 200 || !ok || body["ok"] != true {
		t.Fatalf("got %+v", answer)
	}
	out = captureStdout(t, func() {
		if err := httpInvoke([]string{"/text", "-X", "GET", "-o", "json"}); err != nil {
			t.Fatal(err)
		}
	})
	decodeJSON(t, "cs http invoke", out, &answer)
	if answer.Status != 202 || answer.Body != "plain words" {
		t.Fatalf("got %+v", answer)
	}
}

// cs fn init writes the declarations of the runtime next to the function,
// for an editor; they are the ones the runtime is tested against.
func TestFnInitWritesTheTypes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fn")
	captureStdout(t, func() {
		if err := fnInit([]string{dir}); err != nil {
			t.Fatal(err)
		}
	})
	got, err := os.ReadFile(filepath.Join(dir, "cs.d.ts"))
	if err != nil || string(got) != string(types.JavaScript) {
		t.Fatalf("cs.d.ts: %v", err)
	}
	code, _ := os.ReadFile(filepath.Join(dir, "function.js"))
	if !strings.HasPrefix(string(code), "// @ts-check\n/// <reference path=\"./cs.d.ts\" />") {
		t.Fatalf("function.js does not use cs.d.ts:\n%s", code)
	}
}
