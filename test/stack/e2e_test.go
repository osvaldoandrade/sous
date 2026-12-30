//go:build stack

package stack

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// installation runs Sous as processes of the real binary, with the
// configuration that `make stack-config` writes and ports of their own.
type installation struct {
	t       *testing.T
	dir     string
	config  string
	control string
	gateway string
	invoker string
	ready   []string
	// roles holds the --roles of each process. One entry with the default
	// roles is a whole installation in one process.
	roles   []string
	env     []string
	running []*exec.Cmd
	token   string
	tenant  string
	// consuming says that the consumers of the installation's queues were
	// seen signed in since its processes started (see awaitConsumers).
	consuming bool
}

// setup changes an installation before it starts.
type setup func(in *installation, config string) string

// apart runs the invoker in a process of its own, away from the roles that
// take calls, which reach it over HTTP.
func apart(in *installation, config string) string {
	in.roles = []string{"invoker", "control,gateway"}
	return strings.Replace(config, "cs_invoker_pool:\n", "cs_invoker_pool:\n  url: "+in.invoker+"\n", 1)
}

// inPlace runs functions inside the invoker, and not in processes of their
// own as an installation does when its configuration does not say.
func inPlace(in *installation, config string) string {
	if !strings.Contains(config, "    mode: process\n") {
		in.t.Fatal("the configuration has no isolation mode")
	}
	return strings.Replace(config, "    mode: process\n", "    mode: none\n", 1)
}

// retrying lets work that nobody waits for run up to three times, also after
// an exception, with a second between the attempts.
func retrying(in *installation, config string) string {
	for old, replacement := range map[string]string{
		"    max_attempts: 1 ": "    max_attempts: 3 ",
		"    base_ms: 500\n":   "    base_ms: 1000\n",
		"      - Timeout\n":    "      - Timeout\n      - Exception\n",
	} {
		if !strings.Contains(config, old) {
			in.t.Fatalf("the configuration has no %q", strings.TrimSpace(old))
		}
		config = strings.Replace(config, old, replacement, 1)
	}
	return config
}

func install(t *testing.T, setups ...setup) *installation {
	t.Helper()
	in := &installation{t: t, dir: t.TempDir(), token: stackEnv(t, "SOUS_STACK_ACCESS_TOKEN"), tenant: stackEnv(t, "SOUS_STACK_TENANT"), roles: []string{""}}
	build := exec.Command("go", "build", "-o", in.dir+string(filepath.Separator), "../../cmd/...")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build Sous: %v\n%s", err, out)
	}
	raw, err := os.ReadFile(stackEnv(t, "SOUS_STACK_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	config := string(raw)
	for port, target := range map[string]*string{"8080": &in.control, "8081": &in.gateway, "8082": &in.invoker} {
		addr := freeAddr(t)
		if !strings.Contains(config, "addr: :"+port+"\n") {
			t.Fatalf("the configuration has no service on port %s", port)
		}
		config = strings.Replace(config, "addr: :"+port+"\n", "addr: "+addr+"\n", 1)
		in.ready = append(in.ready, "http://"+addr+"/readyz")
		*target = "http://" + addr
	}
	for _, change := range setups {
		config = change(in, config)
	}
	in.config = filepath.Join(in.dir, "config.yaml")
	if err := os.WriteFile(in.config, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(in.kill)
	in.start()
	return in
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func (in *installation) start() {
	in.t.Helper()
	for i := range in.roles {
		in.startProcess(i)
	}
	in.awaitReady()
	in.consuming = false
}

// awaitConsumers waits until the consumers of the installation's queues are
// signed in, which the readiness of the invoker says. Tikti signs in five
// accounts a minute from one address, and every installation of these tests
// signs its consumers in, so an installation that starts after five others
// gets its sign-in when the minute is over. A test that queued work before
// that would wait for it longer than the work takes, and would time what it
// does not mean to: so the first request of an installation that queues
// work waits here (see request).
//
// It waits for nothing when the invoker does not answer, as in a test that
// stopped it, and goes on after eventualWait whatever the invoker says: what
// the test expects of the queue is for the test to say.
func (in *installation) awaitConsumers() {
	in.t.Helper()
	if in.consuming {
		return
	}
	for deadline := time.Now().Add(eventualWait); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		resp, err := http.Get(in.invoker + "/readyz")
		if err != nil {
			return
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if strings.Contains(string(body), "queue consumers: signed in\n") {
			in.consuming = true
			return
		}
	}
}

// queues reports whether a request has the installation queue work for its
// own consumers: an invocation that nobody waits for, or a schedule.
func queues(method, url string, body []byte) bool {
	if method != http.MethodPost && method != http.MethodPut {
		return false
	}
	return strings.Contains(url, "/schedules") || strings.HasSuffix(url, ":invoke") && bytes.Contains(body, []byte(`"mode":"async"`))
}

// startProcess starts the process with the roles of entry i.
func (in *installation) startProcess(i int) {
	in.t.Helper()
	log, err := os.OpenFile(filepath.Join(in.dir, fmt.Sprintf("cs-server-%d.log", i)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		in.t.Fatal(err)
	}
	args := []string{"--config", in.config}
	if in.roles[i] != "" {
		args = append(args, "--roles", in.roles[i])
	}
	cmd := exec.Command(filepath.Join(in.dir, "cs-server"), args...)
	cmd.Env = append(os.Environ(), in.env...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		in.t.Fatal(err)
	}
	_ = log.Close()
	for len(in.running) <= i {
		in.running = append(in.running, nil)
	}
	in.running[i] = cmd
}

// startupWait is how long the processes of an installation are given to
// answer at /readyz. They take a second or two; on a machine busy with other
// builds and suites they have taken more than thirty.
const startupWait = 90 * time.Second

func (in *installation) awaitReady() {
	in.t.Helper()
	for _, url := range in.ready {
		in.eventuallyWithin(startupWait, "ready at "+url, func() error {
			resp, err := http.Get(url)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if body, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK {
				return fmt.Errorf("%d %s", resp.StatusCode, body)
			}
			return nil
		})
	}
}

// kill stops every process without giving it a chance to finish anything.
func (in *installation) kill() {
	for i := range in.running {
		in.killProcess(i)
	}
	in.running = nil
	if in.t.Failed() {
		for i := range in.roles {
			raw, _ := os.ReadFile(filepath.Join(in.dir, fmt.Sprintf("cs-server-%d.log", i)))
			in.t.Logf("process %d (%s):\n%s", i, in.roles[i], raw[max(0, len(raw)-2000):])
		}
	}
}

func (in *installation) killProcess(i int) {
	if cmd := in.running[i]; cmd != nil {
		_ = cmd.Process.Signal(syscall.SIGKILL)
		_ = cmd.Wait()
		in.running[i] = nil
	}
}

func (in *installation) eventually(what string, check func() error) {
	in.t.Helper()
	in.eventuallyWithin(eventualWait, what, check)
}

// eventualWait is how long the stack is given to do what nobody waits for.
// The work itself takes a second or two. Its consumer may have to sign in
// first, the consumer of a subscription that a test has just created or of
// a process it has just started again, and Tikti may make it wait for the
// next minute (see awaitConsumers).
const eventualWait = 100 * time.Second

// eventuallyWithin runs check until it succeeds, for limit at the most.
func (in *installation) eventuallyWithin(limit time.Duration, what string, check func() error) {
	in.t.Helper()
	deadline := time.Now().Add(limit)
	for {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			in.t.Fatalf("not %s after %v: %v", what, limit, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// deleteLater deletes what path names, under the tenant of the
// installation, when the test ends, however it ends. The stack outlives its
// tests: a schedule or a subscription that a test that failed left behind
// would go on running in the installations of the tests that follow, as
// work of their tenant. One that is gone already is fine, and so is a
// control plane that no longer answers.
func (in *installation) deleteLater(path string) {
	in.t.Cleanup(func() {
		req, err := http.NewRequest(http.MethodDelete, in.control+"/v1/tenants/"+in.tenant+path, nil)
		if err != nil {
			return
		}
		req.Header.Set("Authorization", "Bearer "+in.token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			in.t.Logf("could not delete %s after the test: %v", path, err)
			return
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
			in.t.Logf("could not delete %s after the test: %d", path, resp.StatusCode)
		}
	})
}

func (in *installation) request(method, url string, body any, headers map[string]string) (int, http.Header, []byte) {
	in.t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		in.t.Fatal(err)
	}
	if queues(method, url, raw) {
		in.awaitConsumers()
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(raw))
	if err != nil {
		in.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+in.token)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		in.t.Fatal(err)
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		in.t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, answer
}

// api calls the control plane and decodes its answer into out.
func (in *installation) api(want int, method, path string, body, out any) {
	in.t.Helper()
	status, _, answer := in.request(method, in.control+"/v1/tenants/"+in.tenant+path, body, nil)
	if status != want {
		in.t.Fatalf("%s %s: %d %s, want %d", method, path, status, answer, want)
	}
	if out != nil {
		if err := json.Unmarshal(answer, out); err != nil {
			in.t.Fatalf("%s %s: %v in %s", method, path, err, answer)
		}
	}
}

func (in *installation) functionPath(name string) string {
	return "/namespaces/default/functions/" + name
}

// publish uploads a source file and publishes it under an alias, with a
// timeout of five seconds.
func (in *installation) publish(name, source, alias string) int64 {
	in.t.Helper()
	return in.publishWith(name, source, alias, 5000)
}

func (in *installation) publishWith(name, source, alias string, timeoutMS int) int64 {
	in.t.Helper()
	manifest := fmt.Sprintf(`{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":%d,"memoryMb":64,"maxConcurrency":4},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del","incr"]},"codeq":{"publishTopics":["e2e.*"]},"http":{"allowHosts":[],"timeoutMs":1000}}}`, timeoutMS)
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"function.js": encode(source), "manifest.json": encode(manifest)},
	}, &draft)
	var version struct {
		Version int64 `json:"version"`
	}
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": alias,
		"config": map[string]any{"timeout_ms": timeoutMS, "max_concurrency": 4, "authz": map[string]any{
			"invoke_http_roles": []string{"cs:function:invoke:http", "cs:function:invoke:api"}, "invoke_schedule_roles": []string{"role:worker"},
		}},
	}, &version)
	return version.Version
}

func (in *installation) web(name, ref string, body any, headers map[string]string) (int, http.Header, string) {
	in.t.Helper()
	status, header, answer := in.request(http.MethodPost, in.gateway+"/v1/web/"+in.tenant+"/default/"+name+"/"+ref, body, headers)
	return status, header, string(answer)
}

func (in *installation) wantAnswer(name, want string) {
	in.t.Helper()
	if status, _, answer := in.web(name, "prod", map[string]any{}, nil); status != http.StatusOK || answer != want {
		in.t.Fatalf("%s@prod answered %d %s, want %s", name, status, answer, want)
	}
}

type activation struct {
	Status  string `json:"status"`
	Trigger struct {
		Type string `json:"type"`
	} `json:"trigger"`
}

// The path of a user, on the real Tikti, CefasDB and codeQ: create, publish,
// invoke, read logs, promote and roll back. Then every Sous service is killed,
// and what it stored is still there for the ones that replace it.
func TestFunctionLifecycleSurvivesKilledServices(t *testing.T) {
	in := install(t)
	name := fmt.Sprintf("e2e_%d", time.Now().UnixNano())
	counter := "e2e:" + name
	source := func(version int) string {
		return fmt.Sprintf(`export default async function(event, ctx){
  const n = (cs.kv.get(%q) || 0) + 1;
  cs.kv.set(%q, n);
  cs.log.info("run " + n + " of version %d");
  return { statusCode: 200, body: "v%d/" + n };
}`, counter, counter, version, version)
	}
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name}, nil)
	if v := in.publish(name, source(1), "prod"); v != 1 {
		t.Fatalf("the first version is %d", v)
	}
	in.wantAnswer(name, "v1/1")
	if v := in.publish(name, source(2), "prod"); v != 2 {
		t.Fatalf("the second version is %d", v)
	}
	in.wantAnswer(name, "v2/2")
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/aliases/prod", map[string]any{"version": 1}, nil)
	in.wantAnswer(name, "v1/3")

	// The same request under one key runs once.
	key := map[string]string{"Idempotency-Key": name}
	if status, _, answer := in.web(name, "prod", "same", key); status != http.StatusOK || answer != "v1/4" {
		t.Fatalf("first request with a key: %d %s", status, answer)
	}

	var sync struct {
		ID     string `json:"activation_id"`
		Status string `json:"status"`
		Result struct {
			Body string `json:"body"`
		} `json:"result"`
	}
	in.api(http.StatusOK, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}}, &sync)
	if sync.Status != "success" || sync.Result.Body != "v1/5" {
		t.Fatalf("invocation through the API = %+v", sync)
	}

	in.kill()
	in.start()

	var function struct {
		Aliases []struct {
			Alias   string `json:"alias"`
			Version int64  `json:"version"`
		} `json:"aliases"`
		Latest struct {
			Version int64 `json:"version"`
		} `json:"latest_version"`
	}
	in.api(http.StatusOK, http.MethodGet, in.functionPath(name), nil, &function)
	if function.Latest.Version != 2 || len(function.Aliases) != 1 || function.Aliases[0].Alias != "prod" || function.Aliases[0].Version != 1 {
		t.Fatalf("the function after the restart = %+v", function)
	}
	var record activation
	in.api(http.StatusOK, http.MethodGet, "/activations/"+sync.ID, nil, &record)
	if record.Status != "success" {
		t.Fatalf("the activation after the restart = %+v", record)
	}
	var logs struct {
		Chunks []string `json:"chunks"`
	}
	in.api(http.StatusOK, http.MethodGet, "/activations/"+sync.ID+"/logs", nil, &logs)
	if len(logs.Chunks) != 1 || !strings.Contains(logs.Chunks[0], "run 5 of version 1") {
		t.Fatalf("the log after the restart = %q", logs.Chunks)
	}
	// Another gateway process replays the stored answer, and refuses the key
	// for another request.
	status, header, answer := in.web(name, "prod", "same", key)
	if status != http.StatusOK || answer != "v1/4" || header.Get("X-CS-Idempotency-Replay") != "1" {
		t.Fatalf("repeated request with a key: %d %s, replay %q", status, answer, header.Get("X-CS-Idempotency-Replay"))
	}
	if status, _, answer := in.web(name, "prod", "other", key); status != http.StatusConflict {
		t.Fatalf("another request with the key: %d %s", status, answer)
	}
	in.wantAnswer(name, "v1/6")

	// The token names the tenant; nobody else's functions are in reach.
	foreign := stackEnv(t, "SOUS_STACK_OTHER_TENANT")
	if status, _, answer := in.request(http.MethodGet, in.control+"/v1/tenants/"+foreign+in.functionPath(name), nil, nil); status != http.StatusForbidden {
		t.Fatalf("a function of another tenant: %d %s", status, answer)
	}
}

// Everything that runs without a caller waiting: an asynchronous invocation, a
// message from one function to another, and a schedule. Services are killed
// while work is queued.
func TestAsynchronousWorkSurvivesKilledServices(t *testing.T) {
	in := install(t)
	suffix := fmt.Sprint(time.Now().UnixNano())
	producer, consumer := "producer_"+suffix, "consumer_"+suffix
	topic, seen := "e2e.t"+suffix, "e2e:seen:"+suffix
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": producer}, nil)
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": consumer}, nil)
	in.publish(producer, fmt.Sprintf(`export default async function(event, ctx){
  cs.codeq.publish(%q, { id: event.id });
  return { statusCode: 200, body: "sent" };
}`, topic), "prod")
	in.publish(consumer, fmt.Sprintf(`export default async function(event, ctx){
  if (event && event.read) return { statusCode: 200, body: JSON.stringify(cs.kv.get(%q + event.read)) };
  cs.kv.set(%q + (event.id || "schedule"), ctx.trigger.type);
  return { statusCode: 200, body: "stored" };
}`, seen, seen), "prod")
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/subscriptions", map[string]any{
		"name": "sub_" + suffix, "topic": topic, "mode": "unordered", "ref": map[string]any{"function": consumer, "alias": "prod"},
	}, nil)
	schedule := "sched_" + suffix
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/schedules", map[string]any{
		"name": schedule, "every_seconds": 1, "overlap_policy": "skip", "ref": map[string]any{"function": consumer, "alias": "prod"}, "payload": map[string]any{},
	}, nil)
	in.deleteLater("/namespaces/default/schedules/" + schedule)
	in.deleteLater("/namespaces/default/subscriptions/sub_" + suffix)

	const messages = 10
	var queued []string
	for i := 0; i < messages; i++ {
		var answer struct {
			ID string `json:"activation_id"`
		}
		in.api(http.StatusAccepted, http.MethodPost, in.functionPath(producer)+":invoke", map[string]any{
			"mode": "async", "ref": map[string]any{"alias": "prod"}, "event": map[string]any{"id": fmt.Sprint(i)},
		}, &answer)
		queued = append(queued, answer.ID)
	}
	in.kill()
	in.start()

	// What an invoker held when it was killed returns to the queue once its
	// lease expires, after a minute.
	deadline := time.Now().Add(100 * time.Second)
	for _, id := range queued {
		for {
			status, _, answer := in.request(http.MethodGet, in.control+"/v1/tenants/"+in.tenant+"/activations/"+id, nil, nil)
			var record activation
			_ = json.Unmarshal(answer, &record)
			if status == http.StatusOK && record.Status == "success" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the queued invocation %s is %d %s", id, status, answer)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	stored := func(key, trigger string) func() error {
		return func() error {
			_, _, answer := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(consumer)+":invoke", map[string]any{
				"ref": map[string]any{"alias": "prod"}, "event": map[string]any{"read": key},
			}, nil)
			var got struct {
				Result struct {
					Body string `json:"body"`
				} `json:"result"`
			}
			if err := json.Unmarshal(answer, &got); err != nil || got.Result.Body != `"`+trigger+`"` {
				return fmt.Errorf("%s holds %s", key, answer)
			}
			return nil
		}
	}
	for i := 0; i < messages; i++ {
		in.eventually(fmt.Sprintf("delivered: message %d", i), stored(fmt.Sprint(i), "subscription"))
	}
	in.eventually("run by the schedule", stored("schedule", "schedule"))
}
