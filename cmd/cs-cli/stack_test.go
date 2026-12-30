package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cli"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

// The tenants of the tests, named as those of the local stack.
const (
	tenant      = "acme-dev"
	otherTenant = "globex-dev"
)

// queue plays Tikti and codeQ for the tests: it gives a token of <tenant> for
// the credential tk_<tenant>, says of a token whose it is, and records the
// tasks that are created.
type queue struct {
	t   *testing.T
	url string

	mu    sync.Mutex
	tasks []task
}

// task is a message that reached the queue: whose token created it, on which
// topic, and its envelope.
type task struct {
	tenant, topic string
	envelope      struct {
		Tenant string          `json:"tenant"`
		Type   string          `json:"type"`
		Body   json.RawMessage `json:"body"`
	}
}

func startQueue(t *testing.T) *queue {
	t.Helper()
	q := &queue{t: t}
	server := httptest.NewServer(q)
	t.Cleanup(server.Close)
	q.url = server.URL
	return q
}

func (q *queue) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	switch r.Method + " " + r.URL.Path {
	case "POST /token":
		form, _ := url.ParseQuery(string(body))
		claims, _ := json.Marshal(map[string]any{"tid": strings.TrimPrefix(form.Get("client_secret"), "tk_")})
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "h." + base64.RawURLEncoding.EncodeToString(claims) + ".s", "expires_in": 600})
	case "GET /v1/codeq/whoami":
		of, _ := tikti.TokenTenant(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		_ = json.NewEncoder(w).Encode(map[string]any{"tenantId": of, "scopes": []string{}, "eventTypes": []string{}})
	case "POST /v1/codeq/tasks":
		var created struct {
			Command string          `json:"command"`
			Payload json.RawMessage `json:"payload"`
		}
		got := task{}
		if err := json.Unmarshal(body, &created); err != nil {
			q.t.Errorf("a task that is not JSON: %s", body)
		}
		if err := json.Unmarshal(created.Payload, &got.envelope); err != nil {
			q.t.Errorf("a task without an envelope: %s", body)
		}
		got.topic = created.Command
		got.tenant, _ = tikti.TokenTenant(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		q.mu.Lock()
		q.tasks = append(q.tasks, got)
		q.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"id":"task-1"}`)
	default:
		q.t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (q *queue) created() []task {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]task(nil), q.tasks...)
}

// closedAddr is an address of this machine that nothing listens on.
func closedAddr(t *testing.T) string {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// stackConfig writes the configuration of a Sous server as make stack-config
// writes it: config.example.yaml with the addresses of the services, the
// files of the installation's credentials, and the codeQ credentials of the
// tenants in the in-memory secrets driver. cefasAddr and cefasTokens are
// where CefasDB and its tokens are, and queueURL where codeQ and its tokens
// are; edit changes the example first.
func stackConfig(t *testing.T, cefasAddr, cefasTokens, queueURL string, edit func(string) string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, credential := range map[string]string{"cefasdb.credential": "tk_test\n", "codeq-sous-platform.credential": "tk_sous-platform\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(credential), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	text := string(raw)
	if edit != nil {
		text = edit(text)
	}
	for old, replacement := range map[string]string{
		".stack/run/":                              dir + string(filepath.Separator),
		"      addr: 127.0.0.1:18083\n":            "      addr: " + cefasAddr + "\n      token_url: " + cefasTokens + "\n",
		"      base_url: http://127.0.0.1:18082\n": "      base_url: " + queueURL + "\n      token_url: " + queueURL + "/token\n",
		"      seed: {}\n":                         "      seed:\n        " + tenant + "/codeq/credential: \"tk_" + tenant + "\"\n        " + otherTenant + "/codeq/credential: \"tk_" + otherTenant + "\"\n",
	} {
		if !strings.Contains(text, old) {
			t.Fatalf("config.example.yaml no longer has %q", strings.TrimSpace(old))
		}
		text = strings.ReplaceAll(text, old, replacement)
	}
	path := filepath.Join(dir, "sous.yaml")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// replacing returns an edit of a configuration that puts replacement where
// old is, and fails the test when old is not there.
func replacing(t *testing.T, old, replacement string) func(string) string {
	t.Helper()
	return func(text string) string {
		if !strings.Contains(text, old) {
			t.Fatalf("the configuration has no %q", strings.TrimSpace(old))
		}
		return strings.Replace(text, old, replacement, 1)
	}
}

// standIns are the services of a stack as doubles that speak their
// protocols, and the configuration file of a server that uses them.
type standIns struct {
	cefas  *cefastest.Server
	queue  *queue
	config string
}

func startStandIns(t *testing.T, edit func(string) string) *standIns {
	t.Helper()
	s := &standIns{cefas: cefastest.Start(t), queue: startQueue(t)}
	settings := s.cefas.Config().Plugins.Persistence.CefasDB
	s.config = stackConfig(t, settings.Addr, settings.TokenURL, s.queue.url, edit)
	return s
}

// store opens the storage of the stand-ins as a server of the installation
// would, to see what a run left there.
func (s *standIns) store(t *testing.T) *cefasdb.Store {
	t.Helper()
	cfg, err := config.Load(s.config)
	if err != nil {
		t.Fatal(err)
	}
	store, err := cefasdb.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// result is what one run of cs printed and how it ended.
type result struct {
	stdout, stderr string
	code           int
}

// cs runs the command line as main builds it, with the output of the test
// and a configuration directory of its own.
func cs(t *testing.T, args ...string) result {
	t.Helper()
	var stdout, stderr bytes.Buffer
	a := app()
	a.Stdin, a.Stdout, a.Stderr = strings.NewReader(""), &stdout, &stderr
	a.ConfigDir, a.Keychain = t.TempDir(), nil
	a.LookupEnv = func(string) (string, bool) { return "", false }
	code := a.Run(t.Context(), args)
	return result{stdout: stdout.String(), stderr: stderr.String(), code: code}
}

// invoked runs cs with -o json and decodes the outcome it printed.
func invoked(t *testing.T, args ...string) (api.InvokeResult, result) {
	t.Helper()
	r := cs(t, append(args, "-o", "json")...)
	var res api.InvokeResult
	if err := json.Unmarshal([]byte(r.stdout), &res); err != nil {
		t.Fatalf("cs %s exited %d and printed %q: %v\n%s", strings.Join(args, " "), r.code, r.stdout, err, r.stderr)
	}
	return res, r
}

// function writes a cs-js function whose handler is body, with a manifest
// that lets it keep keys under e2e:, publish to any topic and reach
// api.example.com.
func function(t *testing.T, body string) string {
	t.Helper()
	return functionReaching(t, "api.example.com", body)
}

// functionReaching is function, with a manifest that lets it reach host.
func functionReaching(t *testing.T, host, body string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range map[string]string{
		"manifest.json": `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
"limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":1},
"capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","incr"]},"codeq":{"publishTopics":["*"]},"http":{"allowHosts":["` + host + `"],"timeoutMs":1000}}}`,
		"function.js": "export default async function(event, ctx) {" + body + "}",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// A file that is not the configuration of a Sous server is refused as such,
// before any service is asked for anything, and the command ends as for any
// file it cannot use.
func TestAStackFileThatIsNoConfigurationIsRefused(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	nowhere := closedAddr(t)
	tests := []struct {
		name, file, want string
	}{
		{"a file that is not there", filepath.Join(dir, "missing.yaml"), "no such file or directory"},
		{"a directory", dir, "is a directory"},
		{"a file that is not YAML", write("text.yaml", "this: is: not: yaml\n\t- at all"), "yaml"},
		{"the YAML of something else", write("other.yaml", "name: hello\nversion: 1\n"), "cluster_name is required"},
		{"an empty file", write("empty.yaml", ""), "cluster_name is required"},
		{
			"a configuration without its credential",
			stackConfig(t, nowhere, "http://"+nowhere, "http://"+nowhere, replacing(t, "cefasdb.credential", "no-such.credential")),
			"read plugins.persistence.cefasdb.credential_file",
		},
		{
			"a configuration of a storage cs does not have",
			stackConfig(t, nowhere, "http://"+nowhere, "http://"+nowhere, replacing(t, "    driver: cefasdb\n", "    driver: postgres\n")),
			"unsupported persistence plugin driver: postgres",
		},
		{
			"a configuration whose Cadence trusts a file that holds no certificate",
			stackConfig(t, nowhere, "http://"+nowhere, "http://"+nowhere, replacing(t,
				"    # tls:\n    #   enabled: true\n    #   ca_file: /etc/cadence/ca.pem   # default: the system's authorities\n",
				"    tls:\n      enabled: true\n      ca_file: "+write("ca.pem", "not a certificate")+"\n")),
			"cs_cadence_poller.cadence.tls: ca_file holds no certificate",
		},
	}
	fn := function(t, `return {statusCode: 200}`)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := stack(t.Context(), tt.file, tenant)
			var unusable *cli.StackConfigError
			if !errors.As(err, &unusable) || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("stack = %v, want a *cli.StackConfigError with %q", err, tt.want)
			}
			r := cs(t, "fn", "test", fn, "--stack", tt.file, "--tenant", tenant)
			if r.code != failure.ExitUsage || r.stdout != "" {
				t.Fatalf("exit %d:\n%s%s", r.code, r.stdout, r.stderr)
			}
			for _, want := range []string{"error: " + tt.file + " cannot be used as the configuration of a Sous server", "cause: ", tt.want} {
				if !strings.Contains(r.stderr, want) {
					t.Errorf("the error lacks %q:\n%s", want, r.stderr)
				}
			}
		})
	}
	if _, err := stack(t.Context(), filepath.Join(dir, "missing.yaml"), tenant); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a file that is not there = %v, want one that is fs.ErrNotExist", err)
	}
}

// Services that do not answer are no fault of the file: the command says
// which one did not answer, ends as for anything out of reach, and does not
// run the function.
func TestAStackWhoseServicesDoNotAnswer(t *testing.T) {
	fn := function(t, `cs.kv.set("e2e:ran", true); return {statusCode: 200}`)
	t.Run("nothing runs", func(t *testing.T) {
		nowhere := closedAddr(t)
		file := stackConfig(t, nowhere, "http://"+nowhere, "http://"+nowhere, nil)
		_, err := stack(t.Context(), file, tenant)
		var unusable *cli.StackConfigError
		if err == nil || errors.As(err, &unusable) {
			t.Fatalf("stack = %v, want an error that is not about the file", err)
		}
		r := cs(t, "fn", "test", fn, "--stack", file, "--tenant", tenant)
		if r.code != failure.ExitRetry || r.stdout != "" {
			t.Fatalf("exit %d:\n%s%s", r.code, r.stdout, r.stderr)
		}
		for _, want := range []string{"error: the services that " + file + " names do not answer", "cause: the storage at " + nowhere, "next step: "} {
			if !strings.Contains(r.stderr, want) {
				t.Errorf("the error lacks %q:\n%s", want, r.stderr)
			}
		}
	})
	t.Run("the queue does not", func(t *testing.T) {
		cefas, nowhere := cefastest.Start(t), closedAddr(t)
		settings := cefas.Config().Plugins.Persistence.CefasDB
		file := stackConfig(t, settings.Addr, settings.TokenURL, "http://"+nowhere, nil)
		r := cs(t, "fn", "test", fn, "--stack", file, "--tenant", tenant)
		if r.code != failure.ExitRetry || !strings.Contains(r.stderr, "cause: the queue at http://"+nowhere) {
			t.Fatalf("exit %d:\n%s%s", r.code, r.stdout, r.stderr)
		}
		// The function did not run for a part of its services.
		cfg, err := config.Load(file)
		if err != nil {
			t.Fatal(err)
		}
		store, err := cefasdb.Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		if got, err := store.KVGet(t.Context(), tenant, "e2e:ran"); err != nil || got != "" {
			t.Fatalf("the key of the function holds %q (%v)", got, err)
		}
	})
	t.Run("the storage stops answering", func(t *testing.T) {
		s := startStandIns(t, nil)
		s.cefas.Inject(func(string) cefastest.Fault { return cefastest.Refuse })
		r := cs(t, "fn", "test", fn, "--stack", s.config, "--tenant", tenant)
		if r.code != failure.ExitRetry || !strings.Contains(r.stderr, "cause: the storage at ") || !strings.Contains(r.stderr, "CefasDB is not ready") || len(s.queue.created()) != 0 {
			t.Fatalf("exit %d:\n%s%s", r.code, r.stdout, r.stderr)
		}
	})
}

// With the configuration of a stack, cs fn test runs the function on this
// machine and its calls reach the storage and the queue that file names, as
// the tenant of the command: what it stores is what a server of the
// installation reads for that tenant, and what it publishes is a message of
// the tenant, sent with the tenant's own credential.
func TestFnTestRunsAFunctionOnTheServicesOfAStack(t *testing.T) {
	s := startStandIns(t, nil)
	store := s.store(t)
	ctx := t.Context()
	// What a deployed function of each tenant stored under the same key.
	for name, value := range map[string]string{tenant: `"of acme"`, otherTenant: `"of globex"`} {
		if err := store.KVSet(ctx, name, "e2e:seen", value, 0); err != nil {
			t.Fatal(err)
		}
	}
	fn := function(t, `
  const seen = cs.kv.get("e2e:seen");
  cs.kv.set("e2e:greeting", {from: ctx.tenant, to: event.name});
  const count = cs.kv.incr("e2e:count");
  cs.codeq.publish("e2e.created", {count, name: event.name});
  cs.log.info("ran as " + ctx.tenant);
  return {statusCode: 200, body: JSON.stringify({seen, count, greeting: cs.kv.get("e2e:greeting"), namespace: ctx.namespace})};`)

	for run := 1; run <= 2; run++ {
		res, r := invoked(t, "fn", "test", fn, "--stack", s.config, "--tenant", tenant, "-n", "payments", "--data", `{"name":"ada"}`)
		if r.code != 0 || res.Status != "success" || res.Result == nil {
			t.Fatalf("run %d: exit %d, %+v %+v\n%s", run, r.code, res, res.Error, r.stderr)
		}
		var saw struct {
			Seen      string            `json:"seen"`
			Count     int               `json:"count"`
			Greeting  map[string]string `json:"greeting"`
			Namespace string            `json:"namespace"`
		}
		if err := json.Unmarshal([]byte(res.Result.Body), &saw); err != nil {
			t.Fatalf("run %d: the function answered %q", run, res.Result.Body)
		}
		// The count goes on where the run before left it: the keys are the
		// storage's, and outlive the command.
		if saw.Seen != "of acme" || saw.Count != run || saw.Greeting["from"] != tenant || saw.Greeting["to"] != "ada" || saw.Namespace != "payments" {
			t.Fatalf("run %d: the function saw %+v", run, saw)
		}
		if !strings.Contains(r.stderr, "[info] ran as "+tenant) {
			t.Fatalf("run %d: the log is not on standard error: %q", run, r.stderr)
		}
	}

	// From outside the run: the storage holds the keys of the tenant, and
	// of no other.
	if got, err := store.KVGet(ctx, tenant, "e2e:greeting"); err != nil || got != `{"from":"acme-dev","to":"ada"}` {
		t.Errorf("the storage holds %q for the tenant (%v)", got, err)
	}
	if got, err := store.KVGet(ctx, tenant, "e2e:count"); err != nil || got != "2" {
		t.Errorf("the storage holds the count %q for the tenant (%v)", got, err)
	}
	for _, name := range []string{otherTenant, "local"} {
		if got, err := store.KVGet(ctx, name, "e2e:greeting"); err != nil || got != "" {
			t.Errorf("the storage holds %q for %s (%v)", got, name, err)
		}
	}
	// And the queue got the messages on the tenant's topic, with a token of
	// the tenant.
	tasks := s.queue.created()
	if len(tasks) != 2 {
		t.Fatalf("the queue received %d messages, want 2", len(tasks))
	}
	for i, got := range tasks {
		var body struct {
			Count int    `json:"count"`
			Name  string `json:"name"`
		}
		if err := json.Unmarshal(got.envelope.Body, &body); err != nil {
			t.Fatal(err)
		}
		if got.tenant != tenant || got.topic != "e2e.created" || got.envelope.Tenant != tenant || got.envelope.Type != "RuntimePublish" || body.Count != i+1 || body.Name != "ada" {
			t.Errorf("message %d: %+v with the body %s", i+1, got, got.envelope.Body)
		}
	}

	// Another tenant has keys and topics of its own.
	res, r := invoked(t, "fn", "test", fn, "--stack", s.config, "--tenant", otherTenant, "--data", `{"name":"grace"}`)
	if r.code != 0 || res.Result == nil || !strings.Contains(res.Result.Body, `"seen":"of globex","count":1`) || !strings.Contains(res.Result.Body, `"namespace":"default"`) {
		t.Fatalf("as the other tenant: exit %d, %+v %+v\n%s", r.code, res, res.Error, r.stderr)
	}
	if tasks = s.queue.created(); len(tasks) != 3 || tasks[2].tenant != otherTenant || tasks[2].envelope.Tenant != otherTenant {
		t.Fatalf("the message of the other tenant: %+v", tasks)
	}

	// A tenant the installation has no codeQ credential of publishes
	// nothing, and the function is told why, as on the platform.
	res, r = invoked(t, "fn", "test", fn, "--stack", s.config, "--tenant", "nobody-dev")
	if r.code != failure.ExitFunction || res.Error == nil || !strings.Contains(res.Error.Message, "CS_CODEQ_NOT_CONNECTED") || len(s.queue.created()) != 3 {
		t.Fatalf("as a tenant without a credential: exit %d, %+v %+v", r.code, res, res.Error)
	}

	// Offline, the same function reaches nothing.
	r = cs(t, "fn", "test", fn)
	if r.code != failure.ExitFunction || !strings.Contains(r.stderr, "cs.kv.get is not available") {
		t.Fatalf("offline: exit %d: %q", r.code, r.stderr)
	}
}

// The run is held to what the configuration says of the installation: the
// topics it gave its own queues are refused, whatever the manifest allows,
// and the outcome is cut to its sizes.
func TestFnTestOnAStackKeepsToItsConfiguration(t *testing.T) {
	s := startStandIns(t, func(text string) string {
		text = replacing(t, "      credential_file: .stack/run/codeq-sous-platform.credential\n", "")(text)
		text = replacing(t, "    max_result_bytes: 262144\n", "    max_result_bytes: 2048\n")(text)
		// The installation renamed its queues, and keeps its credential in
		// the file.
		return replacing(t, "    codeq:\n", "    codeq:\n      credential: tk_sous-platform\n      topics:\n        invoke: platform.invoke\n        dlq_invoke: platform.dlq\n")(text)
	})
	for _, topic := range []string{"platform.invoke", "platform.dlq", "cs.invoke"} {
		res, r := invoked(t, "fn", "test", function(t, `cs.codeq.publish("`+topic+`", {forged: true}); return {statusCode: 200}`), "--stack", s.config, "--tenant", tenant)
		if r.code != failure.ExitFunction || res.Error == nil || !strings.Contains(res.Error.Message, "codeq topic is reserved for the platform") {
			t.Fatalf("a message to %s: exit %d, %+v %+v", topic, r.code, res, res.Error)
		}
	}
	if tasks := s.queue.created(); len(tasks) != 0 {
		t.Fatalf("the queue received %+v", tasks)
	}
	res, r := invoked(t, "fn", "test", function(t, `return {statusCode: 200, body: "x".repeat(10000)}`), "--stack", s.config, "--tenant", tenant)
	if r.code != 0 || res.Result == nil || len(res.Result.Body) == 0 || len(res.Result.Body) > 2048 {
		t.Fatalf("a result past the limit of the installation: exit %d, a body of %d bytes", r.code, len(res.Result.Body))
	}
}

// A cs-python function is held to the scratch directory the installation
// gives its interpreters: no file of it grows past
// cs_invoker_pool.limits.python_scratch_mb of the file under --stack.
func TestFnTestOnAStackHoldsAPythonFunctionToTheScratchOfTheInstallation(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("no python3 on the PATH")
	}
	s := startStandIns(t, replacing(t, "    python_scratch_mb: 64\n", "    python_scratch_mb: 1\n"))
	dir := t.TempDir()
	for name, content := range map[string]string{
		"manifest.json": `{"schema":"cs.function.script.v1","runtime":"cs-python","entry":"function.py","handler":"default",
"limits":{"timeoutMs":10000,"memoryMb":64,"maxConcurrency":1},
"capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}}}`,
		"function.py": `
def handler(event, ctx):
    try:
        with open("big", "wb") as f:
            f.write(bytes(2 << 20))
    except OSError as e:
        return {"errno": e.errno}
    return {"errno": 0}
`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	res, r := invoked(t, "fn", "test", dir, "--stack", s.config, "--tenant", tenant)
	// 27 is EFBIG, on Linux and on macOS.
	if r.code != 0 || res.Result == nil || res.Result.Body != `{"errno":27}` {
		t.Fatalf("a file of 2 MB with a scratch of 1 MB: exit %d, %+v %+v\n%s", r.code, res.Result, res.Error, r.stderr)
	}
}

// The requests of the function are held to the egress policy the tenant
// stored, as those of its deployed functions are; a policy that cannot be
// compiled allows no host.
func TestFnTestOnAStackAppliesTheEgressPolicyOfTheTenant(t *testing.T) {
	s := startStandIns(t, nil)
	store := s.store(t)
	fn := function(t, `await cs.http.fetch("https://api.example.com/x"); return {statusCode: 200}`)
	for name, policy := range map[string]domain.EgressPolicy{
		"a policy that lists another host": {AllowedHosts: []string{"good.example.com"}, DefaultDeny: true},
		"a policy that denies the host":    {DeniedHosts: []string{"api.example.com"}},
		"a policy that cannot be compiled": {AllowedCIDRs: []string{"not-a-cidr"}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := store.PutEgressPolicy(t.Context(), tenant, policy); err != nil {
				t.Fatal(err)
			}
			res, r := invoked(t, "fn", "test", fn, "--stack", s.config, "--tenant", tenant)
			if r.code != failure.ExitFunction || res.Error == nil || res.Error.Type != "EgressDenied" || !strings.Contains(res.Error.Message, "CS_EGRESS_DENIED") {
				t.Fatalf("exit %d, %+v %+v", r.code, res, res.Error)
			}
		})
	}
	// The policy is the tenant's: another tenant is not held to it. Its
	// request to an address of this machine, which its manifest allows, is
	// refused by the block of private addresses, which the run keeps as the
	// invoker does, and not by a policy.
	local := functionReaching(t, "127.0.0.1", `await cs.http.fetch("http://127.0.0.1:9/x"); return {statusCode: 200}`)
	res, r := invoked(t, "fn", "test", local, "--stack", s.config, "--tenant", otherTenant)
	if r.code != failure.ExitFunction || res.Error == nil || !strings.Contains(res.Error.Message, "private ip denied") {
		t.Fatalf("a private address: exit %d, %+v %+v", r.code, res, res.Error)
	}
}

// What stack opened is closed by the Close it returns: the storage refuses
// the calls that come after.
func TestTheStackClosesWhatItOpened(t *testing.T) {
	s := startStandIns(t, nil)
	services, err := stack(t.Context(), s.config, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if err := services.Wiring.KV.Set(t.Context(), tenant, "e2e:open", `"yes"`, 0); err != nil {
		t.Fatalf("a key while the services are open: %v", err)
	}
	if services.Close == nil {
		t.Fatal("the services have no Close")
	}
	if err := services.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := services.Wiring.KV.Get(ctx, tenant, "e2e:open"); err == nil {
		t.Fatal("the storage answered after it was closed")
	}
}

// A command that is ended while it waits for the services fails as ended,
// and not as services that do not answer.
func TestTheStackOfACommandThatWasEnded(t *testing.T) {
	s := startStandIns(t, nil)
	// The storage holds its first answer back until the test is over.
	asked, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	s.cefas.Inject(func(string) cefastest.Fault {
		once.Do(func() { close(asked) })
		<-release
		return cefastest.None
	})
	defer close(release)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failed := make(chan error, 1)
	go func() {
		_, err := stack(ctx, s.config, tenant)
		failed <- err
	}()
	select {
	case <-asked:
	case <-time.After(10 * time.Second):
		t.Fatal("the storage was not asked")
	}
	cancel()
	select {
	case err := <-failed:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("stack of a command that was ended = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stack went on waiting for the storage after the command was ended")
	}
}

// closerFunc is a service whose Close is a function.
type closerFunc func() error

func (f closerFunc) Close() error { return f() }

// The services of a run are closed the last one opened first, and one that
// fails to close does not keep the others open.
func TestClosersCloseEveryServiceTheLastFirst(t *testing.T) {
	var closed []string
	stuck := errors.New("the queue would not close")
	note := func(name string, err error) closerFunc {
		return func() error {
			closed = append(closed, name)
			return err
		}
	}
	opened := closers{note("storage", nil), note("secrets", nil), note("queue", stuck)}
	if err := opened.Close(); !errors.Is(err, stuck) {
		t.Fatalf("Close = %v, want the failure of the queue", err)
	}
	if want := []string{"queue", "secrets", "storage"}; !slices.Equal(closed, want) {
		t.Fatalf("closed %q, want %q", closed, want)
	}
	if err := (closers{}).Close(); err != nil {
		t.Fatalf("nothing to close = %v", err)
	}
}
