//go:build stack

package stack

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
)

// localManifest is the manifest of the functions that cs fn test runs here:
// they keep keys under e2e:, as the functions the tests deploy, publish to
// e2e.*, may call the function notify, and may reach host, when it is not
// empty.
func localManifest(host string) string {
	hosts := ""
	if host != "" {
		hosts = strconv.Quote(host)
	}
	return `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
 "limits":{"timeoutMs":10000,"memoryMb":64,"maxConcurrency":1},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","incr"]},"codeq":{"publishTopics":["e2e.*"]},"http":{"allowHosts":[` + hosts + `],"timeoutMs":1000},
 "invoke":{"functions":["notify"]}}}`
}

// localFunction writes a function into the home of c for cs fn test to run:
// source, with the manifest of localManifest. It returns its directory.
func (c *cli) localFunction(name, host, source string) string {
	c.t.Helper()
	c.file(name+"/manifest.json", localManifest(host))
	c.file(name+"/function.js", source)
	return filepath.Join(c.home, name)
}

// testOnStack runs cs fn test on the stack with args and returns the outcome
// it printed and how the command ended.
func (c *cli) testOnStack(args ...string) (api.InvokeResult, result) {
	c.t.Helper()
	r := c.run(append([]string{"fn", "test", "--stack", stackEnv(c.t, "SOUS_STACK_CONFIG"), "-o", "json"}, args...)...)
	var res api.InvokeResult
	if err := json.Unmarshal([]byte(r.stdout), &res); err != nil {
		c.t.Fatalf("cs fn test --stack %s exited %d and printed %q: %s", strings.Join(args, " "), r.code, r.stdout, strings.TrimSpace(r.stderr))
	}
	return res, r
}

// cs fn test --stack runs a function on this machine, in the process of cs,
// and what the function does reaches the real CefasDB and codeQ as its
// tenant. The test proves it from outside the run: a deployed function of
// the tenant reads the keys the run stored, the run reads a key a deployed
// function stored, and a subscription of the installation runs a deployed
// function for each message the run published. The keys outlive the
// command, another tenant has keys of its own, and without --stack the same
// function reaches nothing.
func TestFnTestOnTheStackReachesTheKeysAndTheTopicsOfTheTenant(t *testing.T) {
	in := install(t, refreshingSubscriptions)
	c := newCLI(t, in)
	suffix := fmt.Sprint(time.Now().UnixNano())
	prefix, topic := "e2e:local:"+suffix+":", "e2e.local"+suffix

	// The deployed side: a function that notes each message of the topic,
	// and reads a key under the prefix for {read: key}.
	deployed := "seen_" + suffix
	in.create(deployed, fmt.Sprintf(`export default async function(event, ctx){
  if (event && event.read) return { statusCode: 200, body: JSON.stringify(cs.kv.get(%q + event.read)) };
  cs.kv.set(%q + "got:" + event.id, ctx.trigger.type);
  return { statusCode: 200, body: "noted" };
}`, prefix, prefix))
	subscription := "/namespaces/default/subscriptions/sub_" + suffix
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/subscriptions", map[string]any{
		"name": "sub_" + suffix, "topic": topic, "mode": "unordered", "ref": map[string]any{"function": deployed, "alias": "prod"},
	}, nil)
	defer in.api(http.StatusNoContent, http.MethodDelete, subscription, nil, nil)
	// stored is what a key under the prefix holds, as the deployed function
	// reads it: the JSON of its value, or null.
	stored := func(key string) string { return in.invoke(deployed, map[string]any{"read": key}) }

	// The local side: a function that sets a key, counts its runs, reads
	// what the deployed function noted of the message event.saw, and
	// publishes its event's id to the topic unless told to keep quiet.
	dir := c.localFunction("local_"+suffix, "", fmt.Sprintf(`export default async function(event, ctx){
  const before = cs.kv.get(%q + "greeting");
  cs.kv.set(%q + "greeting", "run " + event.id + " as " + ctx.tenant);
  const count = cs.kv.incr(%q + "count");
  const noted = event.saw ? cs.kv.get(%q + "got:" + event.saw) : null;
  if (!event.quiet) cs.codeq.publish(%q, { id: event.id });
  return { statusCode: 200, body: JSON.stringify({ before, count, noted, tenant: ctx.tenant, namespace: ctx.namespace }) };
}`, prefix, prefix, prefix, prefix, topic))
	type seen struct {
		Before    *string `json:"before"`
		Count     int     `json:"count"`
		Noted     *string `json:"noted"`
		Tenant    string  `json:"tenant"`
		Namespace string  `json:"namespace"`
	}
	run := func(event string, args ...string) seen {
		t.Helper()
		res, r := c.testOnStack(append([]string{dir, "--data", event}, args...)...)
		if r.code != 0 || res.Status != "success" || res.Result == nil {
			t.Fatalf("cs fn test --stack with %s exited %d: %+v %+v\n%s", event, r.code, res, res.Error, r.stderr)
		}
		var got seen
		if err := json.Unmarshal([]byte(res.Result.Body), &got); err != nil {
			t.Fatalf("the function answered %q", res.Result.Body)
		}
		return got
	}

	// Without a tenant, and with no profile to take one from, the command
	// says to pass one, and runs nothing.
	if r := c.run("fn", "test", dir, "--stack", stackEnv(t, "SOUS_STACK_CONFIG")); r.code != 1 || !strings.Contains(r.stderr, "--tenant") {
		t.Fatalf("without a tenant cs fn test --stack exited %d: %q", r.code, r.stderr)
	}
	if got := stored("count"); got != "null" {
		t.Fatalf("a command that was refused left the count %s", got)
	}

	first := run(`{"id":"m1"}`, "--tenant", in.tenant)
	if first.Before != nil || first.Count != 1 || first.Tenant != in.tenant || first.Namespace != "default" {
		t.Fatalf("the first run saw %+v", first)
	}
	// A deployed function of the tenant reads what the run stored.
	if got, want := stored("greeting"), strconv.Quote("run m1 as "+in.tenant); got != want {
		t.Fatalf("the deployed function reads the greeting %s, want %s", got, want)
	}
	if got := stored("count"); got != "1" {
		t.Fatalf("the deployed function reads the count %s, want 1", got)
	}
	// The message reached the tenant's topic: the subscription ran the
	// deployed function for it.
	in.eventually("noted by the subscription: message m1", func() error {
		if got := stored("got:m1"); got != `"subscription"` {
			return fmt.Errorf("the note of m1 is %s", got)
		}
		return nil
	})

	// The tenant of the profile is the tenant of a run that names none.
	// The keys are those of the first run, and the run reads what the
	// deployed function stored meanwhile.
	c.ok("auth", "login", "--api-url", in.control, "--credential-file", c.file("keys/sous", stackEnv(t, "SOUS_STACK_LOGIN_CREDENTIAL")))
	second := run(`{"id":"m2","saw":"m1"}`)
	if second.Before == nil || *second.Before != "run m1 as "+in.tenant || second.Count != 2 || second.Tenant != in.tenant {
		t.Fatalf("the second run saw %+v", second)
	}
	if second.Noted == nil || *second.Noted != "subscription" {
		t.Fatalf("the run does not read what the deployed function stored: %+v", second)
	}
	in.eventually("noted by the subscription: message m2", func() error {
		if got := stored("got:m2"); got != `"subscription"` {
			return fmt.Errorf("the note of m2 is %s", got)
		}
		return nil
	})

	// Another tenant has keys of its own: it sees none of these, and
	// changes none of them.
	other := run(`{"id":"x1","quiet":true}`, "--tenant", stackEnv(t, "SOUS_STACK_OTHER_TENANT"), "-n", "elsewhere")
	if other.Before != nil || other.Count != 1 || other.Tenant != stackEnv(t, "SOUS_STACK_OTHER_TENANT") || other.Namespace != "elsewhere" {
		t.Fatalf("as the other tenant the run saw %+v", other)
	}
	if got, want := stored("greeting"), strconv.Quote("run m2 as "+in.tenant); got != want {
		t.Fatalf("after a run as another tenant the deployed function reads %s, want %s", got, want)
	}
	if got := stored("count"); got != "2" {
		t.Fatalf("after a run as another tenant the count is %s, want 2", got)
	}

	// Offline, the same function reaches nothing, and says how it would.
	if r := c.run("fn", "test", dir, "--data", `{"id":"m3"}`); r.code != 3 || !strings.Contains(r.stderr, "cs.kv.get is not available") || !strings.Contains(r.stderr, "--stack") {
		t.Fatalf("offline cs fn test exited %d: %q", r.code, r.stderr)
	}
	if got := stored("count"); got != "2" {
		t.Fatalf("an offline run changed the count to %s", got)
	}
}

// What a run on the stack may not do, it may not do as on the platform: the
// platform's own topics are refused, a private address is refused, the
// egress policy of the tenant holds, and one function runs, which calls no
// other.
func TestFnTestOnTheStackKeepsToTheRulesOfThePlatform(t *testing.T) {
	in := install(t)
	c := newCLI(t, in)
	suffix := fmt.Sprint(time.Now().UnixNano())
	fails := func(want string, dir string, args ...string) {
		t.Helper()
		res, r := c.testOnStack(append([]string{dir}, args...)...)
		if r.code != 3 || res.Status != "error" || res.Error == nil || !strings.Contains(res.Error.Message, want) {
			t.Fatalf("cs fn test --stack %s exited %d with %+v %+v, want a function that failed with %q", dir, r.code, res, res.Error, want)
		}
	}

	// The queues of the installation are not a tenant's to publish to.
	forged := c.localFunction("forged_"+suffix, "", `export default async function(){
  cs.codeq.publish("cs.invoke", { tenant: "someone", ref: { function: "victim", alias: "prod" } });
  return { statusCode: 200, body: "sent" };
}`)
	fails("codeq topic is reserved for the platform", forged, "--tenant", in.tenant)

	// One function runs here: a call of another says to deploy.
	calling := c.localFunction("calling_"+suffix, "", `export default async function(){
  await cs.invoke("notify@prod", {});
  return { statusCode: 200, body: "called" };
}`)
	fails("cs.invoke is not available", calling, "--tenant", in.tenant)
	fails("cs fn deploy and cs invoke", calling, "--tenant", in.tenant)

	// The gateway of the installation is on this machine, at an address a
	// function may not reach, on the stack as on the platform.
	gatewayHost := strings.Split(strings.TrimPrefix(in.gateway, "http://"), ":")[0]
	private := c.localFunction("private_"+suffix, gatewayHost, fmt.Sprintf(`export default async function(){
  await cs.http.fetch(%q);
  return { statusCode: 200, body: "fetched" };
}`, in.gateway+"/healthz"))
	fails("private ip denied", private, "--tenant", in.tenant)

	// A tenant with an egress policy is held to it. The policy is stored for
	// a tenant of this test alone, which no function of the stack runs as,
	// so that no other test is held to it.
	cfg, err := config.Load(stackEnv(t, "SOUS_STACK_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := cefasdb.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const guarded = "fntest-egress"
	if err := store.PutEgressPolicy(ctx, guarded, domain.EgressPolicy{AllowedHosts: []string{"allowed.example.com"}, DefaultDeny: true}); err != nil {
		t.Fatal(err)
	}
	fetching := c.localFunction("fetching_"+suffix, "api.example.com", `export default async function(){
  await cs.http.fetch("https://api.example.com/");
  return { statusCode: 200, body: "fetched" };
}`)
	fails("CS_EGRESS_DENIED", fetching, "--tenant", guarded)

	// A file that is no configuration, and services that are not there, end
	// the command before the function runs: with 1, and with 2.
	if r := c.run("fn", "test", fetching, "--tenant", in.tenant, "--stack", filepath.Join(c.home, "no-such.yaml")); r.code != 1 || !strings.Contains(r.stderr, "cannot be used as the configuration of a Sous server") {
		t.Fatalf("a configuration that is not there: exit %d: %q", r.code, r.stderr)
	}
	raw, err := os.ReadFile(stackEnv(t, "SOUS_STACK_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	storage := "addr: " + cfg.Plugins.Persistence.CefasDB.Addr + "\n"
	if !strings.Contains(string(raw), storage) {
		t.Fatalf("the configuration of the stack does not name its CefasDB as %s", cfg.Plugins.Persistence.CefasDB.Addr)
	}
	// The same configuration, with its CefasDB where nothing listens.
	nowhere := c.file("nowhere.yaml", strings.Replace(string(raw), storage, "addr: "+freeAddr(t)+"\n", 1))
	if r := c.run("fn", "test", fetching, "--tenant", in.tenant, "--stack", nowhere); r.code != 2 || !strings.Contains(r.stderr, "do not answer") || !strings.Contains(r.stderr, "the storage at ") {
		t.Fatalf("a storage that is not there: exit %d: %q", r.code, r.stderr)
	}
}
