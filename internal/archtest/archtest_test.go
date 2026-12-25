// Package archtest holds the test that keeps the dependencies of the server
// pointing inwards: the domain depends on nothing of Sous but its error
// vocabulary, the use cases on the domain, the adapters on the use cases,
// and only the commands put concrete adapters together.
package archtest

import (
	"encoding/json"
	"errors"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

const module = "github.com/osvaldoandrade/sous/"

type pkg struct {
	ImportPath string
	Imports    []string
	// Deps are every package the non-test files reach through their
	// imports, the imports of those, and so on.
	Deps []string
}

// packages lists every package of the module with the packages its
// non-test files import, directly and through other packages.
func packages(t *testing.T) []pkg {
	t.Helper()
	cmd := exec.Command("go", "list", "-json=ImportPath,Imports,Deps", "github.com/osvaldoandrade/sous/...")
	out, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			t.Fatalf("go list: %v\n%s", err, exit.Stderr)
		}
		t.Fatalf("go list: %v", err)
	}
	var all []pkg
	dec := json.NewDecoder(strings.NewReader(string(out)))
	for {
		var p pkg
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		all = append(all, p)
	}
	return all
}

func local(path string) (string, bool) {
	return strings.CutPrefix(path, module)
}

func isStdlib(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}

func under(path string, roots ...string) bool {
	for _, root := range roots {
		if path == root || strings.HasPrefix(path, root+"/") {
			return true
		}
	}
	return false
}

// pure are the packages of the module that hold rules and computations with
// no I/O of their own, which the use cases may build on.
var pure = []string{
	"internal/domain", "internal/errors", "internal/bundle", "internal/signing", "internal/sbom",
	"internal/scheduler", "internal/cadence/determinism", "internal/runtime/egress", "internal/idempotency",
}

// concrete are the adapters that reach a real service. Only a command puts
// them together.
var concrete = []string{
	"internal/plugins/persistence/cefasdb", "internal/plugins/messaging/codeq", "internal/plugins/authn/tikti",
	"internal/plugins/secrets/vault", "internal/plugins/secrets/memory", "internal/cadence/frontend",
}

// runtimeAdapters are the runtimes besides cs-js. Only a command wires them
// into the registry of its runtimes (runtime.Assembler): no runtime
// registers itself, and no role or worker picks one.
var runtimeAdapters = []string{"internal/runtime/wasm", "internal/runtime/python"}

// cliUses are the packages of the module that the CLI may import: the API
// and its SDK, which it is a shell over, the cs-js runtime of cs fn test, the
// version of the build and, through pure, the rules it shares with the
// server. No role, plugin, use case or configuration of the server.
var cliUses = []string{"api", "client", "internal/cli", "internal/runtime", "internal/version"}

// testSupport are the packages that only tests import. Their doubles speak
// the protocols of the real services, so they may import those adapters.
var testSupport = []string{"internal/testutil"}

func TestDependenciesPointInwards(t *testing.T) {
	for _, p := range packages(t) {
		from, ok := local(p.ImportPath)
		if !ok {
			continue
		}
		for _, imp := range p.Imports {
			to, mine := local(imp)
			if err := allowed(from, imp, to, mine); err != "" {
				t.Errorf("%s imports %s: %s", from, imp, err)
			}
		}
		// A pure package that imported an adapter would carry it into
		// the use cases and the domain unseen: what they reach through
		// their imports keeps to the rules of what they import.
		for _, dep := range p.Deps {
			if to, mine := local(dep); mine {
				if err := reachable(from, to); err != "" {
					t.Errorf("%s reaches %s through its imports: %s", from, dep, err)
				}
			}
		}
	}
}

// reachable returns why from may not reach the package to of the module
// through its imports, directly or not, or "" when it may.
func reachable(from, to string) string {
	switch {
	case under(from, "internal/domain"):
		if !under(to, "internal/domain", "internal/errors") {
			return "the domain reaches nothing of Sous but its error vocabulary"
		}
	case under(from, "internal/app"):
		if !under(to, "internal/app") && !under(to, pure...) {
			return "a use case reaches the domain, other use cases and the pure packages alone, and no plugin or role"
		}
	case under(from, "cmd/cs-cli"):
		// cs fn test --stack gives a function the storage, the queue and the
		// Cadence of an installation through the adapters the invoker uses,
		// which are in internal/hostservices so that cs does not carry a
		// role for them.
		if under(to, "internal/roles") {
			return "the command line links no role of the server: what it shares with one is in a package of its own"
		}
	}
	return ""
}

// allowed returns why from may not import imp, or "" when it may. to is imp
// without the module path when mine.
func allowed(from, imp, to string, mine bool) string {
	switch {
	case under(from, "internal/errors"):
		if !isStdlib(imp) || imp == "net/http" {
			return "the error vocabulary depends on the standard library alone, and not on HTTP"
		}
	case under(from, "internal/domain"):
		if !isStdlib(imp) && (!mine || !under(to, "internal/errors")) {
			return "the domain depends on the standard library and internal/errors alone"
		}
		if imp == "net/http" {
			return "the domain knows nothing of HTTP"
		}
	case under(from, "internal/app"):
		if imp == "net/http" {
			return "a use case knows nothing of HTTP"
		}
		if !isStdlib(imp) && (!mine || !under(to, "internal/app") && !under(to, pure...)) {
			return "a use case depends on the domain, other use cases and the pure packages alone"
		}
	case under(from, "api", "client"):
		if !isStdlib(imp) && (!mine || !under(to, "api")) {
			return "the public API and its client depend on the standard library and api alone"
		}
	case under(from, "internal/cli"):
		if mine && !under(to, cliUses...) && !under(to, pure...) {
			return "the CLI is a shell over the SDK: of the module it uses the API, the SDK, the local runtime and the pure packages alone"
		}
	case under(from, "sdk"):
		// The conformance suite holds the SDKs to the API as a client sees
		// it, so it reaches nothing of the server.
		if !isStdlib(imp) && (!mine || !under(to, "api", "client", "sdk")) {
			return "the conformance suite of the SDKs depends on the standard library, api, client and itself alone"
		}
	}
	if !mine {
		return ""
	}
	if under(to, "cmd") {
		return "nothing imports a command"
	}
	if under(to, testSupport...) && !under(from, testSupport...) {
		return "only tests import the test support"
	}
	if under(to, concrete...) && !under(from, "cmd") && !under(from, concrete...) && !under(from, testSupport...) {
		return "only a command puts concrete adapters together"
	}
	if under(to, runtimeAdapters...) && !under(from, "cmd") && !under(from, runtimeAdapters...) && !under(from, testSupport...) {
		return "only a command wires the runtimes"
	}
	if r, ok := role(from); ok {
		if other, ok := role(to); ok && other != r {
			return "a role does not import another role"
		}
	}
	return ""
}

// role returns the role a package belongs to, for packages under
// internal/roles/<role>.
func role(path string) (string, bool) {
	rest, ok := strings.CutPrefix(path, "internal/roles/")
	if !ok {
		return "", false
	}
	name, _, _ := strings.Cut(rest, "/")
	return name, true
}

// The rules hold for imports they should refuse.
func TestTheRulesRefuseWhatTheySay(t *testing.T) {
	for _, tc := range []struct{ from, imp string }{
		{"internal/domain", "net/http"},
		{"internal/domain", module + "internal/plugins/persistence"},
		{"internal/errors", "net/http"},
		{"internal/app/functions", "net/http"},
		{"internal/app/functions", module + "internal/roles/control"},
		{"internal/app/functions", module + "internal/config"},
		{"internal/roles/gateway", module + "internal/roles/control"},
		{"internal/roles/control", module + "internal/plugins/persistence/cefasdb"},
		{"internal/roles/control", module + "cmd/cs-server"},
		{"client", module + "internal/domain"},
		{"api", module + "internal/domain"},
		{"api/openapi", "gopkg.in/yaml.v3"},
		{"internal/roles/invoker", module + "internal/testutil"},
		{"internal/roles/invoker", module + "internal/runtime/wasm"},
		{"internal/worker", module + "internal/runtime/python"},
		{"internal/cli", module + "internal/roles/control"},
		{"internal/cli", module + "internal/tikti"},
		{"internal/cli/profile", module + "internal/config"},
		{"internal/cli", module + "internal/plugins/persistence/cefasdb"},
		{"internal/cli", module + "internal/hostservices"},
		{"internal/hostservices", module + "internal/plugins/messaging/codeq"},
		{"internal/cli/localrun", module + "internal/runtime/python"},
		{"internal/cli", module + "cmd/cs-cli"},
		{"sdk/conformance", module + "internal/domain"},
		{"sdk/conformance", "gopkg.in/yaml.v3"},
	} {
		to, mine := local(tc.imp)
		if allowed(tc.from, tc.imp, to, mine) == "" {
			t.Errorf("%s may import %s, which the rules forbid", tc.from, tc.imp)
		}
	}
	for _, tc := range []struct{ from, imp string }{
		{"internal/domain", "regexp"},
		{"internal/domain", module + "internal/errors"},
		{"internal/app/functions", module + "internal/domain"},
		{"internal/app/publish", module + "internal/app/functions"},
		{"internal/roles/control", module + "internal/app/functions"},
		{"internal/roles/invoker", module + "internal/hostservices"},
		{"cmd/cs-server", module + "internal/plugins/persistence/cefasdb"},
		{"cmd/cs-server", module + "internal/runtime/wasm"},
		{"cmd/cs-cli", module + "internal/runtime/python"},
		{"cmd/cs-cli", module + "internal/plugins/persistence/cefasdb"},
		{"cmd/cs-cli", module + "internal/hostservices"},
		{"internal/cli", module + "client"},
		{"internal/cli", module + "api"},
		{"internal/cli/localrun", module + "internal/runtime"},
		{"internal/cli/templates", module + "internal/runtime/types"},
		{"internal/cli/fundir", module + "internal/bundle"},
		{"internal/cli", module + "internal/version"},
		{"internal/cli", "github.com/spf13/cobra"},
		{"sdk/conformance", module + "api"},
		{"sdk/conformance", module + "client"},
		{"sdk/conformance/cmd/conformance", module + "sdk/conformance/gosdk"},
	} {
		to, mine := local(tc.imp)
		if why := allowed(tc.from, tc.imp, to, mine); why != "" {
			t.Errorf("%s may not import %s (%s), which the rules allow", tc.from, tc.imp, why)
		}
	}
	if !slices.Contains(pure, "internal/domain") {
		t.Error("the domain is not among the pure packages")
	}
	for _, tc := range []struct{ from, to string }{
		{"internal/app/signing", "internal/plugins/persistence"},
		{"internal/app/schedules", "internal/plugins/messaging"},
		{"internal/app/invocation", "internal/roles/invoker"},
		{"internal/app/functions", "internal/config"},
		{"internal/domain", "internal/bundle"},
		{"cmd/cs-cli", "internal/roles/invoker"},
		{"cmd/cs-cli", "internal/roles"},
	} {
		if reachable(tc.from, tc.to) == "" {
			t.Errorf("%s may reach %s, which the rules forbid", tc.from, tc.to)
		}
	}
	for _, tc := range []struct{ from, to string }{
		{"internal/app/publish", "internal/signing"},
		{"internal/app/publish", "internal/app/functions"},
		{"internal/app/schedules", "internal/domain"},
		{"internal/domain", "internal/errors"},
		{"internal/roles/control", "internal/plugins/messaging"},
		{"cmd/cs-cli", "internal/hostservices"},
		{"cmd/cs-cli", "internal/plugins/messaging/codeq"},
		{"cmd/cs-cli", "internal/cadence/frontend"},
		{"cmd/cs-server", "internal/roles/invoker"},
	} {
		if why := reachable(tc.from, tc.to); why != "" {
			t.Errorf("%s may not reach %s (%s), which the rules allow", tc.from, tc.to, why)
		}
	}
}
