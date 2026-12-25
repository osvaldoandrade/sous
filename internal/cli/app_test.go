package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
	"github.com/osvaldoandrade/sous/internal/version"
)

// harness is a cs whose process is made of buffers, a map and a directory of
// the test.
type harness struct {
	t      *testing.T
	env    map[string]string
	stdin  string
	config string
	now    time.Time
	path   map[string]string
	// keychain is the keychain of the profiles that ask for one; nil for
	// none.
	keychain profile.Keychain
	// stack opens the services of cs fn test --stack; nil for a cs built
	// without them.
	stack func(ctx context.Context, configFile, tenant string) (StackServices, error)
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return &harness{
		t: t, env: map[string]string{}, config: t.TempDir(),
		now:  time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC),
		path: map[string]string{},
	}
}

func (h *harness) app(stdout, stderr *bytes.Buffer) App {
	return App{
		Stdin:     strings.NewReader(h.stdin),
		Stdout:    stdout,
		Stderr:    stderr,
		LookupEnv: func(k string) (string, bool) { v, ok := h.env[k]; return v, ok },
		ConfigDir: h.config,
		Now:       func() time.Time { return h.now },
		Version:   version.Info{Version: "v9.9.9", Commit: "abc", Go: "go1.26"},
		Runtimes: func(w runtime.Wiring) *runtime.Registry {
			return runtime.NewRegistry(append(runtime.Placeholders(), python.New(w), wasm.New(w))...)
		},
		LookPath: func(file string) (string, error) {
			if p, ok := h.path[file]; ok {
				return p, nil
			}
			return "", os.ErrNotExist
		},
		Keychain: h.keychain,
		Stack:    h.stack,
	}
}

// result is what one run of cs printed and how it ended.
type result struct {
	stdout, stderr string
	code           int
}

func (h *harness) run(args ...string) result {
	h.t.Helper()
	var stdout, stderr bytes.Buffer
	code := h.app(&stdout, &stderr).Run(context.Background(), args)
	return result{stdout: stdout.String(), stderr: stderr.String(), code: code}
}

// ok runs cs and fails the test unless it succeeds.
func (h *harness) ok(args ...string) string {
	h.t.Helper()
	r := h.run(args...)
	if r.code != 0 {
		h.t.Fatalf("cs %s exited %d:\n%s%s", strings.Join(args, " "), r.code, r.stdout, r.stderr)
	}
	return r.stdout
}

func TestVersion(t *testing.T) {
	h := newHarness(t)
	if got := h.ok("version"); got != "cs v9.9.9 (commit abc, go1.26)\n" {
		t.Errorf("text: %q", got)
	}
	if got := h.ok("--version"); got != "cs v9.9.9 (commit abc, go1.26)\n" {
		t.Errorf("--version: %q", got)
	}
	var info version.Info
	if err := json.Unmarshal([]byte(h.ok("version", "-o", "json")), &info); err != nil || info.Version != "v9.9.9" {
		t.Errorf("json: %+v %v", info, err)
	}
	if got := h.ok("-o", "yaml", "version"); !strings.Contains(got, "version: v9.9.9\n") {
		t.Errorf("yaml: %q", got)
	}
	if got := h.ok("version", "-o", "table"); !strings.HasPrefix(got, "VERSION") {
		t.Errorf("table: %q", got)
	}
}

// Every command is called wrong in the ways a user may call it wrong, and
// each time cs says how, on standard error, and exits 1.
func TestUsageErrors(t *testing.T) {
	tests := []struct {
		args []string
		want string
	}{
		{nil, "cs needs a command"},
		{[]string{"bogus"}, `unknown command "bogus" for "cs"`},
		{[]string{"fn"}, "cs fn needs a command"},
		{[]string{"fn", "creat"}, `unknown command "creat" for "cs fn"; did you mean create?`},
		{[]string{"fn", "get"}, "<name> is missing: usage: cs fn get <name>"},
		{[]string{"fn", "get", "a", "b"}, "too many arguments: usage: cs fn get <name>"},
		{[]string{"fn", "list", "x"}, `cs fn list takes no arguments, got "x"`},
		{[]string{"fn", "list", "--bogus"}, "unknown flag: --bogus"},
		{[]string{"version", "-o", "xml"}, `unknown output format "xml"`},
		{[]string{"schedule", "create", "s", "--every", "30"}, `required flag(s) "function" not set`},
		{[]string{"schedule", "create", "s", "--function", "f@prod", "--every", "30", "--cron", "* * * * *"}, "none of the others can be"},
		{[]string{"schedule", "create", "s", "--function", "f@prod", "--every", "soon"}, `"soon" is not a number of seconds`},
		{[]string{"schedule", "update"}, "<name> is missing: usage: cs schedule update <name>"},
		{[]string{"schedule", "update", "s", "--cron", "* * * * *"}, `required flag(s) "function" not set`},
		{[]string{"schedule", "update", "s", "--function", "f@prod"}, "at least one of the flags in the group [every cron] is required"},
		{[]string{"schedule", "update", "s", "--function", "f@prod", "--every", "30", "--cron", "* * * * *"}, "none of the others can be"},
		{[]string{"activation", "list", "--since", "yesterday"}, `"yesterday" is neither a duration`},
		{[]string{"auth", "login", "--token", "t", "--credential-file", "f"}, "none of the others can be"},
		{[]string{"fn", "init"}, "<dir> is missing"},
		{[]string{"fn", "init", "x", "--runtime", "ruby"}, `unknown runtime "ruby"`},
	}
	for _, tt := range tests {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			r := newHarness(t).run(tt.args...)
			if r.code != failure.ExitUsage || !strings.Contains(r.stderr, "error: "+tt.want) && !strings.Contains(r.stderr, tt.want) {
				t.Fatalf("exit %d, stderr:\n%s\nwant %q", r.code, r.stderr, tt.want)
			}
			if strings.Contains(r.stdout, "error") {
				t.Fatalf("an error on standard output: %q", r.stdout)
			}
		})
	}
}

// With -o json an error is one JSON object on standard error, in the shape
// of the error envelope of the API.
func TestErrorsAsJSON(t *testing.T) {
	r := newHarness(t).run("fn", "get", "-o", "json")
	var report failure.Report
	if err := json.Unmarshal([]byte(r.stderr), &report); err != nil || r.code != 1 || report.Error.ExitCode != 1 || !strings.Contains(report.Error.Message, "<name> is missing") {
		t.Fatalf("exit %d: %q (%v)", r.code, r.stderr, err)
	}
	r = newHarness(t).run("-o", "yaml", "fn", "get")
	if !strings.HasPrefix(r.stderr, "error: ") {
		t.Fatalf("an error with -o yaml is text: %q", r.stderr)
	}
}

// Every command has a summary and its help, which exits 0.
func TestEveryCommandHasHelp(t *testing.T) {
	h := newHarness(t)
	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		if cmd.Short == "" {
			t.Errorf("%s has no summary", cmd.CommandPath())
		}
		args := append(strings.Fields(strings.TrimPrefix(cmd.CommandPath(), "cs")), "--help")
		out := h.ok(args...)
		if !strings.Contains(out, "Usage:") || !strings.Contains(out, cmd.CommandPath()) {
			t.Errorf("cs %s printed\n%s", strings.Join(args, " "), out)
		}
		for _, child := range cmd.Commands() {
			if child.Name() != cobra.ShellCompRequestCmd && child.Name() != cobra.ShellCompNoDescRequestCmd {
				walk(child)
			}
		}
	}
	walk(h.app(nil, nil).Command())
	// The help of cs lists the exit statuses.
	out := h.ok("--help")
	for _, s := range failure.ExitStatuses() {
		if !strings.Contains(out, s.Meaning) {
			t.Errorf("the help does not say what exit %d means", s.Code)
		}
	}
}

// The names cs had before reach the same commands.
func TestTheOldNamesOfWorkersAndSubscriptions(t *testing.T) {
	h := newHarness(t)
	for _, args := range [][]string{{"cadence", "worker", "create", "--help"}, {"codeq", "subscription", "list", "--help"}} {
		if out := h.ok(args...); !strings.Contains(out, "Usage:") {
			t.Errorf("cs %s: %q", strings.Join(args, " "), out)
		}
	}
	if out := h.ok("--help"); strings.Contains(out, "\n  cadence ") || strings.Contains(out, "\n  codeq ") {
		t.Errorf("the help lists the old names:\n%s", out)
	}
}

func TestCompletion(t *testing.T) {
	h := newHarness(t)
	for shell, want := range map[string]string{"bash": "bash completion", "zsh": "#compdef cs", "fish": "complete -c cs", "powershell": "Register-ArgumentCompleter"} {
		if out := h.ok("completion", shell); !strings.Contains(out, want) {
			t.Errorf("%s: %.200q", shell, out)
		}
	}
	// The values of -o are completed.
	if out := h.ok("__complete", "version", "-o", ""); !strings.Contains(out, "json\n") || !strings.Contains(out, "table\n") {
		t.Errorf("completion of -o: %q", out)
	}
}

func TestLogout(t *testing.T) {
	h := newHarness(t)
	store := filepath.Join(h.config, "sous")
	if err := os.MkdirAll(store, 0o700); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(store, "config.json"), `{"profiles":{"default":{"api_url":"http://x","tenant":"t"}}}`)
	writeFile(t, filepath.Join(store, "credentials.json"), `{"profiles":{"default":{"token":"tok"}}}`)
	var out loggedOut
	if err := json.Unmarshal([]byte(h.ok("auth", "logout", "-o", "json")), &out); err != nil || !out.Removed || out.Profile != "default" {
		t.Fatalf("got %+v %v", out, err)
	}
	if got := h.ok("auth", "logout"); !strings.Contains(got, "nothing: the profile was not logged in") {
		t.Fatalf("a second logout: %q", got)
	}
	if r := h.run("doctor"); !strings.Contains(r.stdout, "not logged in") {
		t.Fatalf("after logout: %q", r.stdout)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// The session of the cs without profiles becomes the profile default the
// first time cs reads the profiles, and cs says so.
func TestTheOldSessionIsMovedToAProfile(t *testing.T) {
	h := newHarness(t)
	writeFile(t, filepath.Join(h.config, "code-sous", "auth.json"), `{"api_url":"http://localhost:8080","tenant":"acme-dev","token":"tok"}`)
	r := h.run("auth", "logout")
	if r.code != 0 || !strings.Contains(r.stderr, `cs: moved the session in `+filepath.Join(h.config, "code-sous", "auth.json")+` to the profile "default"`) {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
	raw, err := os.ReadFile(filepath.Join(h.config, "sous", "config.json"))
	if err != nil || !strings.Contains(string(raw), "acme-dev") {
		t.Fatalf("config.json: %s %v", raw, err)
	}
	if r := h.run("auth", "logout"); strings.Contains(r.stderr, "moved") {
		t.Fatalf("moved twice: %q", r.stderr)
	}
}

func TestDoctorChecksWhatIsLocal(t *testing.T) {
	h := newHarness(t)
	r := h.run("doctor", "-o", "json")
	var checks []check
	if err := json.Unmarshal([]byte(r.stdout), &checks); err != nil {
		t.Fatalf("%v: %q", err, r.stdout)
	}
	byName := map[string]check{}
	for _, c := range checks {
		byName[c.Name] = c
	}
	if byName["profile"].Status != checkFail || byName["python3"].Status != checkWarn ||
		byName["runtime"].Status != checkPass || byName["config-dir"].Status != checkPass {
		t.Fatalf("checks %+v", checks)
	}
	if r.code != failure.ExitUsage || !strings.Contains(r.stderr, "the check profile failed") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
	h.path["python3"] = "/usr/bin/python3"
	if r := h.run("doctor"); !strings.Contains(r.stdout, "/usr/bin/python3") {
		t.Fatalf("python3: %q", r.stdout)
	}
}
