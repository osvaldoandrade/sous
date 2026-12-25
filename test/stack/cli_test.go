//go:build stack

package stack

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
)

// cli runs the `cs` binary as a user would, with a home directory of its own.
type cli struct {
	t    *testing.T
	bin  string
	home string
	env  []string
}

func newCLI(t *testing.T, in *installation) *cli {
	t.Helper()
	return &cli{t: t, bin: filepath.Join(in.dir, "cs-cli"), home: t.TempDir()}
}

// result is what one run of cs printed and how it ended.
type result struct {
	stdout, stderr string
	code           int
}

func (c *cli) run(args ...string) result {
	c.t.Helper()
	cmd := exec.Command(c.bin, args...)
	// Nothing of the developer's own profiles or environment takes part.
	cmd.Env = append([]string{"HOME=" + c.home, "XDG_CONFIG_HOME=" + filepath.Join(c.home, ".config"), "PATH=" + os.Getenv("PATH")}, c.env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	r := result{stdout: stdout.String(), stderr: stderr.String()}
	var exit *exec.ExitError
	switch {
	case errors.As(err, &exit):
		r.code = exit.ExitCode()
	case err != nil:
		c.t.Fatalf("cs %s: %v", strings.Join(args, " "), err)
	}
	return r
}

func (c *cli) ok(args ...string) string {
	c.t.Helper()
	r := c.run(args...)
	if r.code != 0 {
		c.t.Fatalf("cs %s exited %d: %s", strings.Join(args, " "), r.code, strings.TrimSpace(r.stderr))
	}
	return r.stdout
}

// json runs cs with -o json and decodes what it printed into out.
func (c *cli) json(out any, args ...string) {
	c.t.Helper()
	raw := c.ok(append(args, "-o", "json")...)
	if err := json.Unmarshal([]byte(raw), out); err != nil {
		c.t.Fatalf("cs %s -o json printed %q: %v", strings.Join(args, " "), raw, err)
	}
}

// fails runs a command that must fail with the exit status code and, with
// -o json, an error with the API code apiCode, when it is not empty.
func (c *cli) fails(code int, apiCode api.ErrorCode, args ...string) {
	c.t.Helper()
	r := c.run(append(args, "-o", "json")...)
	var report struct {
		Error struct {
			Code     api.ErrorCode `json:"code"`
			ExitCode int           `json:"exit_code"`
		} `json:"error"`
	}
	if r.code != code || json.Unmarshal([]byte(r.stderr), &report) != nil || report.Error.ExitCode != code || report.Error.Code != apiCode {
		c.t.Fatalf("cs %s exited %d with %q; want exit %d and code %q", strings.Join(args, " "), r.code, r.stderr, code, apiCode)
	}
}

// refused runs a command that must fail and explain itself with want.
func (c *cli) refused(want string, args ...string) {
	c.t.Helper()
	r := c.run(args...)
	if r.code == 0 || !strings.Contains(r.stderr, want) {
		c.t.Fatalf("cs %s = %d %q; want an error with %q", strings.Join(args, " "), r.code, r.stderr, want)
	}
}

func (c *cli) file(name, content string) string {
	c.t.Helper()
	path := filepath.Join(c.home, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		c.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		c.t.Fatal(err)
	}
	return path
}

// configFile finds a file of the profiles of cs, wherever the platform keeps
// user configuration.
func (c *cli) configFile(name string) string {
	c.t.Helper()
	var found string
	_ = filepath.WalkDir(c.home, func(path string, d os.DirEntry, err error) error {
		if err == nil && d.Name() == name && filepath.Base(filepath.Dir(path)) == "sous" {
			found = path
		}
		return nil
	})
	if found == "" {
		c.t.Fatalf("cs stored no %s", name)
	}
	return found
}

// credentials returns the credential cs stored for the profile default.
func (c *cli) credentials() map[string]any {
	c.t.Helper()
	raw, err := os.ReadFile(c.configFile("credentials.json"))
	if err != nil {
		c.t.Fatal(err)
	}
	var creds struct {
		Profiles map[string]map[string]any `json:"profiles"`
	}
	if err := json.Unmarshal(raw, &creds); err != nil {
		c.t.Fatal(err)
	}
	return creds.Profiles["default"]
}

// newSDK returns a client of the Go SDK for the tenant of the key, which the
// CLI is held to.
func newSDK(t *testing.T, in *installation, key string) *client.Client {
	t.Helper()
	tokens, err := client.NewAPIKeySource(key, client.APIKeyOptions{BaseURL: in.control})
	if err != nil {
		t.Fatal(err)
	}
	cl, err := client.New(client.Options{BaseURL: in.control, GatewayURL: in.gateway, Tenant: in.tenant, TokenSource: tokens})
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

// same fails the test unless what the CLI printed and what the SDK read are
// the same value, field for field in JSON.
func same(t *testing.T, what string, fromCLI, fromSDK any) {
	t.Helper()
	cliJSON, err := json.Marshal(fromCLI)
	if err != nil {
		t.Fatal(err)
	}
	sdkJSON, err := json.Marshal(fromSDK)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(cliJSON, sdkJSON) {
		t.Fatalf("%s: the CLI printed\n%s\nthe SDK read\n%s", what, cliJSON, sdkJSON)
	}
}

func source(version int) string {
	return fmt.Sprintf(`export default async function(event, ctx){
  cs.log.info("run of version %d");
  if (event && event.fail) throw new Error("asked to fail");
  return { statusCode: 200, body: "v%d" };
}`, version, version)
}

// The path of a user who has only the `cs` binary, the address of Sous and an
// API key that the tenant's administrator created in Tikti: log in, write,
// test, deploy, publish, invoke, read the logs, roll back. What the CLI does
// and prints is what the Go SDK reads from the same installation, and the
// profile outlives its tokens and the Sous services.
func TestCLILogsInWithAnAPIKeyAndRunsTheFunctionLifecycle(t *testing.T) {
	in := install(t)
	c := newCLI(t, in)
	ctx := context.Background()
	tenant := in.tenant
	keyValue := stackEnv(t, "SOUS_STACK_LOGIN_CREDENTIAL")
	key := c.file("keys/sous", keyValue+"\n")
	sdk := newSDK(t, in, keyValue)

	c.refused("not logged in", "fn", "create", "anything")

	// What is not a key of this installation's "sous" client does not log in,
	// and leaves no profile behind.
	c.fails(1, "", "auth", "login", "--api-url", in.control, "--credential-file", c.file("keys/wrong", "tk_not_a_key"))
	c.refused("Tikti refused the API key", "auth", "login", "--api-url", in.control, "--credential-file", c.file("keys/wrong", "tk_not_a_key"))
	// A real key of the same tenant, but for codeQ: Tikti gives it a token and
	// Sous does not take it.
	c.refused("refused the token: CS_AUTHN_INVALID_TOKEN", "auth", "login", "--api-url", in.control,
		"--credential-file", c.file("keys/codeq", stackEnv(t, "SOUS_STACK_TENANT_CREDENTIAL")))
	c.refused(`the login is for tenant "`+tenant+`"`, "auth", "login", "--api-url", in.control, "--credential-file", key,
		"--tenant", stackEnv(t, "SOUS_STACK_OTHER_TENANT"))
	c.refused("not logged in", "auth", "whoami")

	// The CLI asks the control plane where Tikti is.
	if out := c.ok("auth", "login", "--api-url", in.control, "--gateway-url", in.gateway, "--credential-file", key); !strings.Contains(out, "(tenant "+tenant+")") {
		t.Fatalf("login printed %q", out)
	}
	var who struct {
		Subject string   `json:"subject"`
		Tenant  string   `json:"tenant"`
		Roles   []string `json:"roles"`
	}
	c.json(&who, "auth", "whoami")
	sdkWho, err := sdk.Auth.Whoami(ctx)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "whoami", who.Roles, sdkWho.Roles)
	if !strings.HasPrefix(who.Subject, "apikey:") || who.Tenant != tenant {
		t.Fatalf("whoami printed %+v", who)
	}
	// The key is not allowed everything: the action the stack leaves out of
	// the client is not among its roles, and the CLI and the SDK are refused
	// it alike.
	c.fails(1, api.CodeAuthzDenied, "signing-key", "rotate")
	if _, err := sdk.SigningKeys.Rotate(ctx); client.ErrorCodeOf(err) != api.CodeAuthzDenied {
		t.Fatalf("the SDK rotated a key: %v", err)
	}
	for _, name := range []string{"credentials.json", "config.json"} {
		if info, err := os.Stat(c.configFile(name)); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("%s has mode %v (%v), want 0600", name, info.Mode().Perm(), err)
		}
	}
	if raw, _ := os.ReadFile(c.configFile("config.json")); strings.Contains(string(raw), keyValue) {
		t.Fatal("config.json holds the API key")
	}

	// Write a function, test it here, and deploy it.
	name := fmt.Sprintf("cli_%d", time.Now().UnixNano())
	dir := filepath.Join(c.home, name)
	c.ok("fn", "init", dir)
	c.file(name+"/function.js", source(1))
	var local api.InvokeResult
	c.json(&local, "fn", "test", dir)
	if local.Status != "success" || local.Result.Body != "v1" {
		t.Fatalf("cs fn test printed %+v", local)
	}
	roles := "cs:function:invoke:api,cs:function:invoke:http"
	c.ok("fn", "deploy", dir, "--alias", "prod", "--invoke-http-roles", roles)
	var fnFromCLI api.FunctionDetail
	c.json(&fnFromCLI, "fn", "get", name)
	fnFromSDK, err := sdk.Functions.Get(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "the function", fnFromCLI, fnFromSDK)

	invoke := func(event string) api.InvokeResult {
		t.Helper()
		var res api.InvokeResult
		c.json(&res, "invoke", name+"@prod", "--data", event)
		return res
	}
	first := invoke(`{}`)
	if first.Status != "success" || first.Result.Body != "v1" {
		t.Fatalf("the first version answered %+v", first)
	}
	if logs := c.ok("logs", first.ActivationID); !strings.Contains(logs, "run of version 1") {
		t.Fatalf("cs logs printed %q", logs)
	}
	var entries []api.LogEntry
	for line := range strings.SplitSeq(strings.TrimSpace(c.ok("logs", first.ActivationID, "-o", "json")), "\n") {
		var e api.LogEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("cs logs -o json printed %q", line)
		}
		entries = append(entries, e)
	}
	var sdkEntries []api.LogEntry
	for e, err := range sdk.Logs.List(ctx, first.ActivationID, client.ListOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		sdkEntries = append(sdkEntries, e)
	}
	same(t, "the log", entries, sdkEntries)
	var activation api.Activation
	c.json(&activation, "activation", "get", first.ActivationID)
	sdkActivation, err := sdk.Activations.Get(ctx, first.ActivationID)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "the activation", activation, sdkActivation)

	// A function that ran and failed ends the command with 3.
	if r := c.run("invoke", name+"@prod", "--data", `{"fail":true}`); r.code != 3 || !strings.Contains(r.stderr, "asked to fail") {
		t.Fatalf("a failed invocation exited %d: %q", r.code, r.stderr)
	}

	// Publish v2, then roll prod back to v1.
	c.file(name+"/function.js", source(2))
	c.ok("publish", name, dir, "--alias", "prod", "--invoke-http-roles", roles)
	if res := invoke(`{}`); res.Result.Body != "v2" {
		t.Fatalf("after the second publication the alias answered %+v", res)
	}
	var versions []api.Version
	c.json(&versions, "fn", "versions", name)
	sdkVersions := []api.Version{}
	for v, err := range sdk.Versions.List(ctx, name, client.ListOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		sdkVersions = append(sdkVersions, v)
	}
	same(t, "the versions", versions, sdkVersions)
	c.ok("fn", "rollback", name, "--alias", "prod")
	if alias, err := sdk.Aliases.Get(ctx, name, "prod"); err != nil || alias.Version != 1 {
		t.Fatalf("after the rollback the SDK reads %+v (%v)", alias, err)
	}
	if res := invoke(`{}`); res.Result.Body != "v1" {
		t.Fatalf("after the rollback the alias answered %+v", res)
	}

	// Errors of the API end the CLI with the status their code says, as the
	// SDK reads them.
	c.fails(1, api.CodeNotFound, "fn", "get", "no_such_function")
	if _, err := sdk.Functions.Get(ctx, "no_such_function"); !client.IsNotFound(err) {
		t.Fatalf("the SDK: %v", err)
	}
	c.fails(1, api.CodeNotFound, "invoke", name+"@no_such_alias")

	// Tokens of an API key last minutes. With a token that is past its time,
	// and that nobody would accept, the next command gets another one from
	// Tikti and stores it.
	path := c.configFile("credentials.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var creds map[string]map[string]map[string]any
	if err := json.Unmarshal(raw, &creds); err != nil {
		t.Fatal(err)
	}
	creds["profiles"]["default"]["token"], creds["profiles"]["default"]["token_expires_at"] = "expired", 1
	raw, _ = json.Marshal(creds)
	c.file(strings.TrimPrefix(path, c.home), string(raw))
	if res := invoke(`{}`); res.Result.Body != "v1" {
		t.Fatalf("with an expired token the alias answered %+v", res)
	}
	renewed := c.credentials()
	expires, _ := renewed["token_expires_at"].(float64)
	if renewed["token"] == "expired" || int64(expires) <= time.Now().Unix() || renewed["api_key"] != keyValue {
		t.Fatalf("the credential was not renewed: token of %d chars, expires at %v", len(fmt.Sprint(renewed["token"])), renewed["token_expires_at"])
	}

	// The same token opens the HTTP gateway, through cs http and curl alike.
	if out := c.ok("http", name+"@prod", "-d", "{}"); out != "v1\n" {
		t.Fatalf("cs http printed %q", out)
	}
	in.token = strings.TrimSpace(c.ok("auth", "token"))
	in.wantAnswer(name, "v1")
	// It is a token of this tenant only.
	if status, _, answer := in.request(http.MethodGet, in.control+"/v1/tenants/"+stackEnv(t, "SOUS_STACK_OTHER_TENANT")+in.functionPath(name), nil, nil); status != http.StatusForbidden {
		t.Fatalf("a function of another tenant with the key's token: %d %s", status, answer)
	}

	// The profile does not depend on anything the Sous services keep in
	// memory.
	in.kill()
	in.start()
	if res := invoke(`{}`); res.Result.Body != "v1" {
		t.Fatalf("after the restart the alias answered %+v", res)
	}

	c.ok("fn", "delete", name)
	if _, err := sdk.Functions.Get(ctx, name); !client.IsNotFound(err) {
		t.Fatalf("after cs fn delete the SDK reads: %v", err)
	}
	c.ok("auth", "logout")
	c.refused("not logged in", "invoke", name+"@prod")
}

// What cs creates of the triggers of a function is what the SDK reads, and
// what cs deletes is gone.
func TestCLITriggersAreWhatTheSDKReads(t *testing.T) {
	in := install(t)
	c := newCLI(t, in)
	ctx := context.Background()
	keyValue := stackEnv(t, "SOUS_STACK_LOGIN_CREDENTIAL")
	sdk := newSDK(t, in, keyValue)
	c.ok("auth", "login", "--api-url", in.control, "--credential-file", c.file("keys/sous", keyValue))
	suffix := fmt.Sprint(time.Now().UnixNano())
	name := "trig_" + suffix
	dir := filepath.Join(c.home, name)
	c.ok("fn", "init", dir)
	c.file(name+"/function.js", source(1))
	c.ok("fn", "deploy", dir, "--alias", "prod", "--invoke-http-roles", "cs:function:invoke:api", "--invoke-schedule-roles", "role:worker",
		"--invoke-cadence-roles", "role:cadence")

	// A schedule.
	sched := "sched_" + suffix
	var created api.Schedule
	c.json(&created, "schedule", "create", sched, "--function", name+"@prod", "--every", "1h", "--data", `{"k":1}`)
	in.deleteLater("/namespaces/default/schedules/" + sched)
	if created.EverySeconds != 3600 || created.Ref.Alias != "prod" {
		t.Fatalf("cs schedule create printed %+v", created)
	}
	c.json(&created, "schedule", "get", sched)
	fromSDK, err := sdk.Schedules.Get(ctx, sched)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "the schedule", created, fromSDK)
	var schedules []api.Schedule
	c.json(&schedules, "schedule", "list")
	if !containsName(schedules, sched, func(s api.Schedule) string { return s.Name }) {
		t.Fatalf("cs schedule list printed %+v", schedules)
	}
	var updated api.Schedule
	c.json(&updated, "schedule", "update", sched, "--function", name+"@1", "--cron", "0 4 * * *", "--tz", "UTC", "--overlap", "queue", "--data", `{"k":2}`)
	if fromSDK, err = sdk.Schedules.Get(ctx, sched); err != nil || fromSDK.Cron != "0 4 * * *" || fromSDK.EverySeconds != 0 || fromSDK.Ref.Version != 1 ||
		fromSDK.OverlapPolicy != "queue" || fromSDK.CreatedAtMS != created.CreatedAtMS || !fromSDK.Enabled {
		t.Fatalf("after cs schedule update the SDK reads %+v (%v); the schedule was created as %+v", fromSDK, err, created)
	}
	same(t, "the updated schedule", updated, fromSDK)
	c.fails(1, api.CodeNotFound, "schedule", "update", "none_"+suffix, "--function", name+"@prod", "--every", "1h")
	c.ok("schedule", "delete", sched)
	if _, err := sdk.Schedules.Get(ctx, sched); !client.IsNotFound(err) {
		t.Fatalf("after cs schedule delete the SDK reads: %v", err)
	}
	c.fails(1, api.CodeNotFound, "schedule", "get", sched)

	// A worker binding, under its old name too.
	worker := "worker_" + suffix
	var binding api.WorkerBinding
	c.json(&binding, "worker", "create", worker, "--domain", "sous-test", "--tasklist", "tl_"+suffix, "--worker-id", "w_"+suffix,
		"--activity", "Echo="+name+"@prod", "--pollers", "2", "--disabled")
	if binding.Name != worker {
		t.Fatalf("cs worker create printed %+v", binding)
	}
	c.json(&binding, "worker", "get", worker)
	bindingFromSDK, err := sdk.Workers.Get(ctx, worker)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "the worker binding", binding, bindingFromSDK)
	if binding.Enabled || binding.Pollers.Activity != 2 || binding.ActivityMap["Echo"].Function != name {
		t.Fatalf("cs worker create printed %+v", binding)
	}
	c.ok("cadence", "worker", "update", worker, "--domain", "sous-test", "--tasklist", "tl_"+suffix, "--worker-id", "w_"+suffix,
		"--activity", "Echo="+name+"@1", "--activity", "Other="+name+"@prod", "--disabled")
	c.json(&binding, "worker", "get", worker)
	if bindingFromSDK, err = sdk.Workers.Get(ctx, worker); err != nil || len(bindingFromSDK.ActivityMap) != 2 {
		t.Fatalf("after cs cadence worker update the SDK reads %+v (%v)", bindingFromSDK, err)
	}
	same(t, "the updated worker binding", binding, bindingFromSDK)
	c.ok("worker", "delete", worker)
	if _, err := sdk.Workers.Get(ctx, worker); !client.IsNotFound(err) {
		t.Fatalf("after cs worker delete the SDK reads: %v", err)
	}

	// A subscription, disabled and enabled.
	sub := "sub_" + suffix
	var subscription api.Subscription
	c.json(&subscription, "subscription", "create", sub, "--topic", "cli.sub"+suffix, "--function", name+"@prod")
	if subscription.Name != sub || !subscription.Enabled {
		t.Fatalf("cs subscription create printed %+v", subscription)
	}
	c.json(&subscription, "subscription", "get", sub)
	subFromSDK, err := sdk.Subscriptions.Get(ctx, sub)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "the subscription", subscription, subFromSDK)
	c.json(&subscription, "codeq", "subscription", "disable", sub)
	if subFromSDK, err = sdk.Subscriptions.Get(ctx, sub); err != nil || subFromSDK.Enabled || subscription.Enabled {
		t.Fatalf("after cs subscription disable: %+v / %+v (%v)", subscription, subFromSDK, err)
	}
	c.json(&subscription, "subscription", "update", sub, "--topic", "cli.sub"+suffix, "--function", name+"@1", "--mode", "unordered", "--max-concurrency", "2")
	if subFromSDK, err = sdk.Subscriptions.Get(ctx, sub); err != nil || subFromSDK.Ref.Version != 1 || subFromSDK.Mode != "unordered" {
		t.Fatalf("after cs subscription update the SDK reads %+v (%v)", subFromSDK, err)
	}
	c.ok("subscription", "enable", sub)
	var subs []api.Subscription
	c.json(&subs, "subscription", "list")
	if !containsName(subs, sub, func(s api.Subscription) string { return s.Name }) {
		t.Fatalf("cs subscription list printed %+v", subs)
	}
	c.ok("subscription", "delete", sub)
	if _, err := sdk.Subscriptions.Get(ctx, sub); !client.IsNotFound(err) {
		t.Fatalf("after cs subscription delete the SDK reads: %v", err)
	}
}

// The session of the cs without profiles becomes a profile that works.
func TestCLIMovesTheOldSessionToAProfile(t *testing.T) {
	in := install(t)
	c := newCLI(t, in)
	keyValue := stackEnv(t, "SOUS_STACK_LOGIN_CREDENTIAL")
	c.ok("auth", "login", "--api-url", in.control, "--credential-file", c.file("keys/sous", keyValue))
	cred := c.credentials()
	// The session file of the earlier cs, where os.UserConfigDir puts it.
	configDir := filepath.Dir(filepath.Dir(c.configFile("config.json")))
	session, _ := json.Marshal(map[string]any{
		"api_url": in.control, "tenant": in.tenant, "token": cred["token"], "token_expires_at": cred["token_expires_at"],
		"token_url": stackEnv(t, "SOUS_STACK_TIKTI_URL") + "/v1/oauth2/token", "credential": keyValue,
	})
	if err := os.RemoveAll(filepath.Join(configDir, "sous")); err != nil {
		t.Fatal(err)
	}
	c.file(strings.TrimPrefix(filepath.Join(configDir, "code-sous", "auth.json"), c.home), string(session))
	r := c.run("auth", "whoami")
	if r.code != 0 || !strings.Contains(r.stderr, `to the profile "default"`) || !strings.Contains(r.stdout, in.tenant) {
		t.Fatalf("exit %d: %s%s", r.code, r.stdout, r.stderr)
	}
	if _, err := os.Stat(filepath.Join(configDir, "code-sous", "auth.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the old session is still there: %v", err)
	}
}

func containsName[T any](items []T, name string, nameOf func(T) string) bool {
	for _, item := range items {
		if nameOf(item) == name {
			return true
		}
	}
	return false
}

// In CI, cs runs on variables alone, with an API key it exchanges in memory,
// and writes no file; the profile in use is the one cs profile use chose.
func TestCLIRunsOnVariablesAlone(t *testing.T) {
	in := install(t)
	ctx := context.Background()
	keyValue := stackEnv(t, "SOUS_STACK_LOGIN_CREDENTIAL")
	c := newCLI(t, in)
	c.env = []string{"CS_API_URL=" + in.control, "CS_CREDENTIAL=" + keyValue}
	var who struct {
		Tenant string `json:"tenant"`
	}
	c.json(&who, "auth", "whoami")
	if who.Tenant != in.tenant {
		t.Fatalf("whoami printed the tenant %q", who.Tenant)
	}
	var namespaces []api.Namespace
	c.json(&namespaces, "namespace", "list")
	fromSDK := []api.Namespace{}
	for ns, err := range newSDK(t, in, keyValue).Namespaces.List(ctx, client.ListOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		fromSDK = append(fromSDK, ns)
	}
	same(t, "the namespaces", namespaces, fromSDK)
	var written []string
	_ = filepath.WalkDir(c.home, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			written = append(written, path)
		}
		return nil
	})
	if len(written) != 0 {
		t.Fatalf("cs wrote %v", written)
	}

	// Two profiles, and the one in use.
	c.env = nil
	key := c.file("keys/sous", keyValue)
	c.ok("auth", "login", "--api-url", in.control, "--credential-file", key)
	c.ok("auth", "login", "--profile", "other", "--api-url", in.control, "--credential-file", key, "-n", "elsewhere")
	c.ok("profile", "use", "other")
	var shown struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
		Current   bool   `json:"current"`
	}
	c.json(&shown, "profile", "show")
	if shown.Name != "other" || shown.Namespace != "elsewhere" || !shown.Current {
		t.Fatalf("cs profile show printed %+v", shown)
	}
	c.ok("profile", "delete", "other")
	c.json(&shown, "profile", "show")
	if shown.Name != "default" {
		t.Fatalf("after the delete of the profile in use, cs profile show printed %+v", shown)
	}
}

// A publish that cs signs with --sign-key reaches the control plane as one
// that the SDK signs: with a key that is not the tenant's, both are refused
// alike. The stack grants no rotation of signing keys, so no key of the
// tenant can sign here. A signed publish of a manifest with imports is
// refused by both before anything is sent.
func TestCLISignsAsTheSDKDoes(t *testing.T) {
	in := install(t)
	c := newCLI(t, in)
	ctx := context.Background()
	keyValue := stackEnv(t, "SOUS_STACK_LOGIN_CREDENTIAL")
	sdk := newSDK(t, in, keyValue)
	c.ok("auth", "login", "--api-url", in.control, "--credential-file", c.file("keys/sous", keyValue))
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	kid := "kid_000000000000"
	raw, _ := json.Marshal(api.RotatedSigningKey{KID: kid, Algorithm: "ed25519", PublicKey: public, PrivateKey: private})
	key := c.file("keys/acme.key", string(raw))

	suffix := fmt.Sprint(time.Now().UnixNano())
	name := "signed_" + suffix
	dir := filepath.Join(c.home, name)
	c.ok("fn", "init", dir)
	c.file(name+"/function.js", source(1))
	r := c.run("fn", "deploy", dir, "--sign-key", key, "-o", "json")
	var report struct {
		Error struct {
			Code api.ErrorCode `json:"code"`
		} `json:"error"`
	}
	if r.code != 1 || json.Unmarshal([]byte(r.stderr), &report) != nil {
		t.Fatalf("a publish signed with a key that is not the tenant's: exit %d: %s", r.code, r.stderr)
	}
	if code := report.Error.Code; code != api.CodeSignatureKeyNotFound && code != api.CodeSignatureInvalid {
		t.Fatalf("the signed publish was refused with %s", code)
	}
	_, err = sdk.Functions.Deploy(ctx, dir, client.DeployOptions{Name: name, Sign: client.Ed25519Signer(kid, private)})
	if got := client.ErrorCodeOf(err); got != report.Error.Code {
		t.Fatalf("the CLI was refused with %s, the SDK with %s (%v)", report.Error.Code, got, err)
	}

	// A manifest with imports.
	withImports := "imports_" + suffix
	importsDir := filepath.Join(c.home, withImports)
	c.ok("fn", "init", importsDir)
	manifest, err := os.ReadFile(filepath.Join(importsDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	c.file(withImports+"/lib.js", "export const x = 1;")
	c.file(withImports+"/manifest.json", strings.Replace(string(manifest), `"handler": "default",`, `"handler": "default", "imports": {"lib": {"path": "lib.js"}},`, 1))
	if r := c.run("fn", "deploy", importsDir, "--sign-key", key); r.code != 1 || !strings.Contains(r.stderr, "the publish cannot be signed") {
		t.Fatalf("a signed deploy of a manifest with imports: exit %d: %s", r.code, r.stderr)
	}
	if _, err := sdk.Functions.Deploy(ctx, importsDir, client.DeployOptions{Sign: client.Ed25519Signer(kid, private)}); !errors.Is(err, client.ErrNotSignable) {
		t.Fatalf("the SDK: %v", err)
	}
	if _, err := sdk.Functions.Get(ctx, withImports); !client.IsNotFound(err) {
		t.Fatalf("a deploy that could not be signed created the function: %v", err)
	}
}
