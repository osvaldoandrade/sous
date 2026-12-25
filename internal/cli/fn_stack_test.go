package cli

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// A cs built without the services of a stack says so, and --tenant alone
// says what it is for: neither is taken for a flag cs does not have.
func TestFnTestStackFlagsWithoutAStack(t *testing.T) {
	fn := writeJS(t, `return {statusCode: 200}`)
	tests := []struct {
		name string
		args []string
		want []string
	}{
		{"a build without the support", []string{"fn", "test", fn, "--stack", "sous.yaml", "--tenant", "acme"}, []string{"this build of cs cannot run a function on a stack", "cs fn deploy"}},
		{"a tenant without a stack", []string{"fn", "test", fn, "--tenant", "acme"}, []string{"--tenant names whom the function runs as on a stack", "--stack"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newHarness(t).run(tt.args...)
			if r.code != failure.ExitUsage {
				t.Fatalf("exit %d: %q", r.code, r.stderr)
			}
			for _, want := range tt.want {
				if !strings.Contains(r.stderr, want) {
					t.Errorf("the error lacks %q: %q", want, r.stderr)
				}
			}
			if strings.Contains(r.stderr, "unknown flag") || r.stdout != "" {
				t.Errorf("stdout %q, stderr %q", r.stdout, r.stderr)
			}
		})
	}
}

// fakeStack is a stack made of doubles: keys in memory, a queue that
// records, and a count of what was opened and closed.
type fakeStack struct {
	t  *testing.T
	kv *runtime.MemoryKV
	// policy is the egress policy of every tenant; nil for none.
	policy *egress.Policy
	// openErr fails the opening, and closeErr the closing.
	openErr, closeErr error

	mu        sync.Mutex
	opened    []string
	closed    int
	published []string
	// late counts the calls that reached the services while none were open.
	late int
}

func newFakeStack(t *testing.T) *fakeStack {
	t.Helper()
	return &fakeStack{t: t, kv: runtime.NewMemoryKV()}
}

// open is the App.Stack of the double.
func (s *fakeStack) open(_ context.Context, configFile, tenant string) (StackServices, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opened = append(s.opened, configFile+" as "+tenant)
	if s.openErr != nil {
		return StackServices{}, s.openErr
	}
	services := StackServices{
		Wiring: runtime.Wiring{KV: fakeStackKV{s}, CodeQ: fakeStackQueue{s}},
		Close: func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.closed++
			return s.closeErr
		},
	}
	if s.policy != nil {
		matcher, err := egress.Compile(*s.policy)
		if err != nil {
			s.t.Fatal(err)
		}
		services.Egress = matcher
	}
	return services, nil
}

// use counts a call that comes while no services are open: before they
// were opened, or once they were closed.
func (s *fakeStack) use() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed >= len(s.opened) {
		s.late++
	}
}

// state returns what was opened, how often the services were closed, what
// was published, and how many calls came too late.
func (s *fakeStack) state() (opened []string, closed int, published []string, late int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.opened), s.closed, slices.Clone(s.published), s.late
}

// key returns what the key of a tenant holds.
func (s *fakeStack) key(tenant, key string) string {
	s.t.Helper()
	value, err := s.kv.Get(context.Background(), tenant, key)
	if err != nil {
		s.t.Fatal(err)
	}
	return value
}

type fakeStackKV struct{ s *fakeStack }

func (k fakeStackKV) Get(ctx context.Context, tenant, key string) (string, error) {
	k.s.use()
	return k.s.kv.Get(ctx, tenant, key)
}

func (k fakeStackKV) Set(ctx context.Context, tenant, key, value string, ttlSeconds int) error {
	k.s.use()
	return k.s.kv.Set(ctx, tenant, key, value, ttlSeconds)
}

func (k fakeStackKV) Del(ctx context.Context, tenant, key string) error {
	k.s.use()
	return k.s.kv.Del(ctx, tenant, key)
}

func (k fakeStackKV) Incr(ctx context.Context, tenant, key string, delta int64, ttlSeconds int) (int64, error) {
	k.s.use()
	return k.s.kv.Incr(ctx, tenant, key, delta, ttlSeconds)
}

func (k fakeStackKV) SetIf(ctx context.Context, tenant, key, value string, cond domain.KVCondition, ttlSeconds int) (bool, error) {
	k.s.use()
	return k.s.kv.SetIf(ctx, tenant, key, value, cond, ttlSeconds)
}

type fakeStackQueue struct{ s *fakeStack }

func (q fakeStackQueue) Publish(_ context.Context, tenant, topic string, payload any) error {
	q.s.use()
	q.s.mu.Lock()
	defer q.s.mu.Unlock()
	q.s.published = append(q.s.published, tenant+" "+topic+" "+runtime.JSONString(payload))
	return nil
}

// onStack returns a cs whose --stack opens s.
func onStack(t *testing.T, s *fakeStack) *harness {
	t.Helper()
	h := newHarness(t)
	h.stack = s.open
	return h
}

// writeStackJS writes a cs-js function whose handler is body and whose
// manifest lets it keep keys under k:, publish to jobs.*, reach
// api.example.com and call the function notify.
func writeStackJS(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "manifest.json"), `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
"limits":{"timeoutMs":2000,"memoryMb":64,"maxConcurrency":1},
"capabilities":{"kv":{"prefixes":["k:"],"ops":["get","set","incr"]},"codeq":{"publishTopics":["jobs.*"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1000},
"invoke":{"functions":["notify"]}}}`)
	writeFile(t, filepath.Join(dir, "function.js"), "export default async function(event, ctx) {"+body+"}")
	return dir
}

// usesTheServices is a handler that reads a key, sets one, counts and
// publishes, and answers with what it saw.
const usesTheServices = `
  const seen = cs.kv.get("k:seen");
  cs.kv.set("k:greeting", "hi from " + ctx.tenant);
  const count = cs.kv.incr("k:count");
  cs.codeq.publish("jobs.created", {count});
  return {statusCode: 200, body: JSON.stringify({seen, count, tenant: ctx.tenant, namespace: ctx.namespace, principal: ctx.principal.sub})};`

// With --stack, the function runs here and its cs.kv and cs.codeq calls
// reach the services the program opened for the file, as the tenant and in
// the namespace of the command; what was opened is closed once the function
// ended, and not before.
func TestFnTestOnAStackReachesTheServicesAsTheTenant(t *testing.T) {
	s := newFakeStack(t)
	// What a deployed function of the tenant stored, and one of another.
	for tenant, value := range map[string]string{"acme": `"of acme"`, "other": `"of other"`} {
		if err := s.kv.Set(context.Background(), tenant, "k:seen", value, 0); err != nil {
			t.Fatal(err)
		}
	}
	fn := writeStackJS(t, usesTheServices)
	h := onStack(t, s)
	for run := 1; run <= 2; run++ {
		r := h.run("fn", "test", fn, "--stack", "conf/sous.yaml", "--tenant", "acme", "-n", "payments", "-o", "json")
		var res api.InvokeResult
		if err := json.Unmarshal([]byte(r.stdout), &res); err != nil || r.code != 0 {
			t.Fatalf("run %d: exit %d, %v:\n%s%s", run, r.code, err, r.stdout, r.stderr)
		}
		var saw struct {
			Seen      string `json:"seen"`
			Count     int    `json:"count"`
			Tenant    string `json:"tenant"`
			Namespace string `json:"namespace"`
			Principal string `json:"principal"`
		}
		if res.Status != "success" || res.Result == nil || json.Unmarshal([]byte(res.Result.Body), &saw) != nil {
			t.Fatalf("run %d: got %+v %+v", run, res, res.Error)
		}
		// The count goes on from one run to the next: the keys outlive the
		// command.
		if saw.Seen != "of acme" || saw.Count != run || saw.Tenant != "acme" || saw.Namespace != "payments" || saw.Principal != "cli" {
			t.Fatalf("run %d: the function saw %+v", run, saw)
		}
	}
	if got := s.key("acme", "k:greeting"); got != `"hi from acme"` {
		t.Errorf("the key of the tenant holds %q", got)
	}
	for _, tenant := range []string{"local", "other"} {
		if got := s.key(tenant, "k:greeting"); got != "" {
			t.Errorf("the run wrote %q to the keys of %s", got, tenant)
		}
	}
	opened, closed, published, late := s.state()
	if want := []string{"conf/sous.yaml as acme", "conf/sous.yaml as acme"}; !slices.Equal(opened, want) {
		t.Errorf("the services were opened for %q, want %q", opened, want)
	}
	if want := []string{`acme jobs.created {"count":1}`, `acme jobs.created {"count":2}`}; !slices.Equal(published, want) {
		t.Errorf("the queue received %q, want %q", published, want)
	}
	if closed != 2 || late != 0 {
		t.Errorf("two runs closed the services %d times, and %d calls came after", closed, late)
	}
}

// The tenant a function runs as on a stack is the first of --tenant, the
// variable and the profile in use, and its namespace the first of
// --namespace, the variable and the profile's, or else default, as every
// command resolves them. Without any tenant the command says to pass one,
// and opens nothing.
func TestFnTestOnAStackResolvesTheTenantAndTheNamespace(t *testing.T) {
	saved := profile.Profile{APIURL: "http://prod", Tenant: "of-profile", Namespace: "profilens"}
	bare := profile.Profile{APIURL: "http://prod"}
	tests := []struct {
		name          string
		saved         *profile.Profile
		env           map[string]string
		args          []string
		wantTenant    string
		wantNamespace string
		wantErr       []string
	}{
		{"the flags", &saved, map[string]string{EnvTenant: "of-env", EnvNamespace: "envns"}, []string{"--tenant", "of-flag", "--namespace", "flagns"}, "of-flag", "flagns", nil},
		{"the environment", &saved, map[string]string{EnvTenant: "of-env", EnvNamespace: "envns"}, nil, "of-env", "envns", nil},
		{"the profile", &saved, nil, nil, "of-profile", "profilens", nil},
		{"a flag and the profile", &saved, nil, []string{"--tenant", "of-flag"}, "of-flag", "profilens", nil},
		{"the default namespace", &bare, map[string]string{EnvTenant: "of-env"}, nil, "of-env", "default", nil},
		{"no profile and a flag", nil, nil, []string{"--tenant", "t_abc123"}, "t_abc123", "default", nil},
		{"no tenant in the profile", &bare, nil, nil, "", "", []string{"no tenant to run the function as", "--tenant"}},
		{"no tenant at all", nil, nil, nil, "", "", []string{"no tenant to run the function as", "--tenant"}},
		{"a tenant that is none", &saved, nil, []string{"--tenant", "Acme Corp"}, "", "", []string{"Acme Corp", "is not a tenant"}},
		{"a namespace that is none", &saved, nil, []string{"-n", "x"}, "", "", []string{"is not a namespace"}},
	}
	fn := writeStackJS(t, `return {statusCode: 200, body: ctx.tenant + " " + ctx.namespace + " " + ctx.trigger.source.path}`)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newFakeStack(t)
			h := onStack(t, s)
			for k, v := range tt.env {
				h.env[k] = v
			}
			if tt.saved != nil {
				store := profile.NewStore(h.config)
				if err := store.Save(context.Background(), profile.DefaultName, *tt.saved, profile.Credential{Token: "tok"}); err != nil {
					t.Fatal(err)
				}
			}
			r := h.run(append([]string{"fn", "test", fn, "--stack", "sous.yaml", "-o", "json"}, tt.args...)...)
			opened, closed, _, _ := s.state()
			if tt.wantErr != nil {
				if r.code != failure.ExitUsage || len(opened) != 0 {
					t.Fatalf("exit %d, opened %q: %q", r.code, opened, r.stderr)
				}
				for _, want := range tt.wantErr {
					if !strings.Contains(r.stderr, want) {
						t.Errorf("the error lacks %q: %q", want, r.stderr)
					}
				}
				return
			}
			var res api.InvokeResult
			if err := json.Unmarshal([]byte(r.stdout), &res); err != nil || r.code != 0 || res.Result == nil {
				t.Fatalf("exit %d, %v:\n%s%s", r.code, err, r.stdout, r.stderr)
			}
			want := tt.wantTenant + " " + tt.wantNamespace + " /v1/tenants/" + tt.wantTenant + "/namespaces/" + tt.wantNamespace + "/functions/local:invoke"
			if res.Result.Body != want {
				t.Errorf("the function ran as %q, want %q", res.Result.Body, want)
			}
			if !slices.Equal(opened, []string{"sous.yaml as " + tt.wantTenant}) || closed != 1 {
				t.Errorf("opened %q, closed %d times", opened, closed)
			}
		})
	}
}

// Without --stack nothing is opened, whatever the profile says: the run is
// offline, as the tenant local.
func TestFnTestWithoutStackStaysOffline(t *testing.T) {
	s := newFakeStack(t)
	h := onStack(t, s)
	h.env[EnvTenant], h.env[EnvNamespace] = "acme", "payments"
	r := h.run("fn", "test", writeStackJS(t, `return {statusCode: 200, body: ctx.tenant + " " + ctx.namespace}`), "-n", "elsewhere", "-o", "json")
	var res api.InvokeResult
	if err := json.Unmarshal([]byte(r.stdout), &res); err != nil || r.code != 0 || res.Result == nil || res.Result.Body != "local local" {
		t.Fatalf("exit %d, %v:\n%s%s", r.code, err, r.stdout, r.stderr)
	}
	r = h.run("fn", "test", writeStackJS(t, usesTheServices))
	if r.code != failure.ExitFunction || !strings.Contains(r.stderr, "cs.kv.get is not available") || !strings.Contains(r.stderr, "--stack") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
	if opened, _, published, _ := s.state(); len(opened) != 0 || len(published) != 0 {
		t.Fatalf("a run without --stack opened %q and published %q", opened, published)
	}
}

// One function runs: on a stack, a call of cs.invoke fails with an error
// that says to deploy the function, and the command ends as for any
// function that failed, with what it opened closed.
func TestFnTestOnAStackRefusesCsInvoke(t *testing.T) {
	s := newFakeStack(t)
	r := onStack(t, s).run("fn", "test", writeStackJS(t, `await cs.invoke("notify@prod", {}); return {statusCode: 200}`), "--stack", "sous.yaml", "--tenant", "acme")
	if r.code != failure.ExitFunction {
		t.Fatalf("exit %d: %s%s", r.code, r.stdout, r.stderr)
	}
	for _, want := range []string{"cs.invoke is not available", "cs fn deploy and cs invoke"} {
		if !strings.Contains(r.stderr, want) {
			t.Errorf("the error lacks %q: %q", want, r.stderr)
		}
	}
	if strings.Contains(r.stderr, "--stack") {
		t.Errorf("the error of cs.invoke names --stack, which does not make it work: %q", r.stderr)
	}
	if _, closed, _, _ := s.state(); closed != 1 {
		t.Errorf("after a function that failed the services were closed %d times", closed)
	}
}

// The requests of the function are held to the egress policy the program
// read for the tenant: a host it refuses is refused before anything is
// sent, with the code of the policy.
func TestFnTestOnAStackAppliesTheEgressPolicy(t *testing.T) {
	s := newFakeStack(t)
	s.policy = &egress.Policy{AllowedHosts: []string{"other.example.com"}, DefaultDeny: true}
	r := onStack(t, s).run("fn", "test", writeStackJS(t, `await cs.http.fetch("https://api.example.com/x"); return {statusCode: 200}`),
		"--stack", "sous.yaml", "--tenant", "acme", "-o", "json")
	var res api.InvokeResult
	if err := json.Unmarshal([]byte(r.stdout), &res); err != nil || r.code != failure.ExitFunction {
		t.Fatalf("exit %d, %v:\n%s%s", r.code, err, r.stdout, r.stderr)
	}
	if res.Status != "error" || res.Error == nil || res.Error.Type != "EgressDenied" || !strings.Contains(res.Error.Message, "CS_EGRESS_DENIED") {
		t.Fatalf("got %+v %+v", res, res.Error)
	}
}

// A stack that cannot be opened fails the command before the function runs:
// as a file that cannot be used when the program says so, which repeating
// does not cure, and otherwise as services that do not answer, which it
// may.
func TestFnTestOnAStackThatCannotBeOpened(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		wantCode int
		want     []string
	}{
		{
			"a file that is no configuration",
			&StackConfigError{Err: errors.New("cluster_name is required")},
			failure.ExitUsage,
			[]string{"error: conf/sous.yaml cannot be used as the configuration of a Sous server", "cause: cluster_name is required", "next step: "},
		},
		{
			"a file that is not there",
			&StackConfigError{Err: &os.PathError{Op: "open", Path: "conf/sous.yaml", Err: os.ErrNotExist}},
			failure.ExitUsage,
			[]string{"error: conf/sous.yaml cannot be used as the configuration of a Sous server", "cause: open conf/sous.yaml: file does not exist"},
		},
		{
			"services that do not answer",
			errors.New("CefasDB is not ready: connection refused"),
			failure.ExitRetry,
			[]string{"error: the services that conf/sous.yaml names do not answer", "cause: CefasDB is not ready: connection refused", "next step: "},
		},
		{"a command that was interrupted", context.Canceled, failure.ExitUsage, []string{"error: interrupted"}},
	}
	fn := writeStackJS(t, usesTheServices)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newFakeStack(t)
			s.openErr = tt.err
			r := onStack(t, s).run("fn", "test", fn, "--stack", "conf/sous.yaml", "--tenant", "acme")
			if r.code != tt.wantCode || r.stdout != "" {
				t.Fatalf("exit %d, want %d:\n%s%s", r.code, tt.wantCode, r.stdout, r.stderr)
			}
			for _, want := range tt.want {
				if !strings.Contains(r.stderr, want) {
					t.Errorf("the error lacks %q:\n%s", want, r.stderr)
				}
			}
			if _, _, published, _ := s.state(); len(published) != 0 {
				t.Errorf("the function ran: it published %q", published)
			}
		})
	}
	// With -o json the failure is the report of every failure of cs.
	s := newFakeStack(t)
	s.openErr = errors.New("codeQ is not ready")
	r := onStack(t, s).run("fn", "test", fn, "--stack", "conf/sous.yaml", "--tenant", "acme", "-o", "json")
	var report failure.Report
	if err := json.Unmarshal([]byte(r.stderr), &report); err != nil || report.Error.ExitCode != failure.ExitRetry || report.Error.Cause != "codeQ is not ready" {
		t.Fatalf("stderr %q (%v)", r.stderr, err)
	}
}

// What is wrong with the command itself is said before anything is opened:
// a mistake in a flag or in the directory does not need the stack to be up.
func TestFnTestOnAStackChecksTheCommandFirst(t *testing.T) {
	fn := writeStackJS(t, usesTheServices)
	tests := []struct {
		args []string
		want string
	}{
		{[]string{fn, "--trigger", "email"}, `unknown trigger "email"`},
		{[]string{fn, "--env", "NOEQUALS"}, `--env "NOEQUALS": write NAME=VALUE`},
		{[]string{fn, "--data", "{"}, "the event is not JSON"},
		{[]string{t.TempDir()}, "no manifest.json in"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			s := newFakeStack(t)
			r := onStack(t, s).run(append([]string{"fn", "test", "--stack", "sous.yaml", "--tenant", "acme"}, tt.args...)...)
			if r.code != failure.ExitUsage || !strings.Contains(r.stderr, tt.want) {
				t.Fatalf("exit %d: %q", r.code, r.stderr)
			}
			if opened, _, _, _ := s.state(); len(opened) != 0 {
				t.Fatalf("the services were opened for %q", opened)
			}
		})
	}
}

// A close that fails is reported, and the command ends as its function did.
func TestFnTestOnAStackReportsACloseThatFails(t *testing.T) {
	s := newFakeStack(t)
	s.closeErr = errors.New("the connection was gone")
	r := onStack(t, s).run("fn", "test", writeStackJS(t, usesTheServices), "--stack", "sous.yaml", "--tenant", "acme")
	if r.code != 0 || !strings.Contains(r.stderr, "warning: could not close the services of sous.yaml: the connection was gone") || !strings.Contains(r.stdout, ": success in ") {
		t.Fatalf("exit %d:\n%s%s", r.code, r.stdout, r.stderr)
	}
}

// The help of cs fn test tells of both ways to run a function here.
func TestFnTestHelpTellsOfTheStack(t *testing.T) {
	// The help is wrapped: its words are what it tells.
	help := strings.Join(strings.Fields(newHarness(t).ok("fn", "test", "--help")), " ")
	for _, want := range []string{"--stack", "--tenant", "cs.kv", "cs.codeq", "cs.http", "cs.invoke", "egress policy", "private addresses", "cs fn deploy"} {
		if !strings.Contains(help, want) {
			t.Errorf("the help lacks %q:\n%s", want, help)
		}
	}
}

// A function of every runtime reaches the services of the stack as its
// tenant: the runtimes of the program are built from the wiring of the run.
func TestFnTestOnAStackRunsEveryRuntime(t *testing.T) {
	const capabilities = `"limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":1},
"capabilities":{"kv":{"prefixes":["k:"],"ops":["get","set","incr"]},"codeq":{"publishTopics":["jobs.*"]},"http":{"allowHosts":[],"timeoutMs":1000}}}`
	t.Run("cs-wasm", func(t *testing.T) {
		// A module that adds one to the key with cs_kv_incr, traps unless
		// the host says it did, and answers nothing.
		const key = "k:count"
		module := wasmmod.Module{
			Imports: []wasmmod.Import{{
				Name:    "cs_kv_incr",
				Params:  []wasmmod.ValueType{wasmmod.I32, wasmmod.I32, wasmmod.I64, wasmmod.I32, wasmmod.I32},
				Results: []wasmmod.ValueType{wasmmod.I32},
			}},
			Data: []byte(key),
			Handle: slices.Concat(
				wasmmod.I32Const(0), wasmmod.I32Const(int32(len(key))), wasmmod.I64Const(1), wasmmod.I32Const(0), wasmmod.I32Const(1024),
				wasmmod.Call(0), []byte{0x04, 0x40, 0x00, 0x0b}, wasmmod.ReturnEmpty, // if; unreachable; end
			),
		}.Build()
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "manifest.json"), `{"schema":"cs.function.script.v1","runtime":"cs-wasm","entry":"module.wasm","handler":"default",`+capabilities)
		writeFile(t, filepath.Join(dir, "module.wasm"), string(module))
		s := newFakeStack(t)
		h := onStack(t, s)
		for run := 1; run <= 2; run++ {
			if r := h.run("fn", "test", dir, "--stack", "sous.yaml", "--tenant", "acme"); r.code != 0 {
				t.Fatalf("run %d: exit %d:\n%s%s", run, r.code, r.stdout, r.stderr)
			}
		}
		if got := s.key("acme", key); got != "2" {
			t.Fatalf("after two runs the count of the tenant is %q", got)
		}
	})
	t.Run("cs-python", func(t *testing.T) {
		if _, err := exec.LookPath("python3"); err != nil {
			t.Skip("python3 is not installed")
		}
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "manifest.json"), `{"schema":"cs.function.script.v1","runtime":"cs-python","entry":"function.py","handler":"default",`+capabilities)
		writeFile(t, filepath.Join(dir, "function.py"), `import cs
def handler(event, ctx):
    count = cs.kv.incr("k:count")
    cs.kv.set("k:by", ctx["tenant"])
    cs.codeq.publish("jobs.py", {"count": count})
    return {"statusCode": 200, "body": "%s %s %d" % (ctx["tenant"], ctx["namespace"], count)}
`)
		s := newFakeStack(t)
		r := onStack(t, s).run("fn", "test", dir, "--stack", "sous.yaml", "--tenant", "acme", "-n", "payments", "-o", "json")
		var res api.InvokeResult
		if err := json.Unmarshal([]byte(r.stdout), &res); err != nil || r.code != 0 || res.Result == nil || res.Result.Body != "acme payments 1" {
			t.Fatalf("exit %d, %v:\n%s%s", r.code, err, r.stdout, r.stderr)
		}
		if got := s.key("acme", "k:by"); got != `"acme"` {
			t.Errorf("the key of the tenant holds %q", got)
		}
		if _, _, published, late := s.state(); !slices.Equal(published, []string{`acme jobs.py {"count":1}`}) || late != 0 {
			t.Errorf("the queue received %q, and %d calls came after the services were closed", published, late)
		}
	})
}
