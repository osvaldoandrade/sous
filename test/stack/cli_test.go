//go:build stack

package stack

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// cli runs the `cs` binary as a user would, with a home directory of its own.
type cli struct {
	t    *testing.T
	bin  string
	home string
}

func newCLI(t *testing.T, in *installation) *cli {
	t.Helper()
	return &cli{t: t, bin: filepath.Join(in.dir, "cs-cli"), home: t.TempDir()}
}

func (c *cli) run(args ...string) (string, error) {
	c.t.Helper()
	cmd := exec.Command(c.bin, args...)
	// Nothing of the developer's own session or environment takes part.
	cmd.Env = []string{"HOME=" + c.home, "XDG_CONFIG_HOME=" + filepath.Join(c.home, ".config"), "PATH=" + os.Getenv("PATH")}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("%v: %s", err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func (c *cli) ok(args ...string) string {
	c.t.Helper()
	out, err := c.run(args...)
	if err != nil {
		c.t.Fatalf("cs %s: %v", strings.Join(args, " "), err)
	}
	return out
}

// refused runs a command that must fail and explain itself with want.
func (c *cli) refused(want string, args ...string) {
	c.t.Helper()
	out, err := c.run(args...)
	if err == nil || !strings.Contains(err.Error(), want) {
		c.t.Fatalf("cs %s = %q, %v; want an error with %q", strings.Join(args, " "), out, err, want)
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

// sessionFile finds the session the CLI stored, wherever the platform keeps
// user configuration.
func (c *cli) sessionFile() string {
	c.t.Helper()
	var found string
	_ = filepath.WalkDir(c.home, func(path string, d os.DirEntry, err error) error {
		if err == nil && d.Name() == "auth.json" {
			found = path
		}
		return nil
	})
	if found == "" {
		c.t.Fatal("the CLI stored no session")
	}
	return found
}

func (c *cli) session() map[string]any {
	c.t.Helper()
	raw, err := os.ReadFile(c.sessionFile())
	if err != nil {
		c.t.Fatal(err)
	}
	var session map[string]any
	if err := json.Unmarshal(raw, &session); err != nil {
		c.t.Fatal(err)
	}
	return session
}

// invoke calls name@prod through the CLI and returns what the function answered.
func (c *cli) invoke(name string) (body, activation string) {
	c.t.Helper()
	var answer struct {
		ID     string `json:"activation_id"`
		Status string `json:"status"`
		Result struct {
			Body string `json:"body"`
		} `json:"result"`
	}
	out := c.ok("fn", "invoke", name+"@prod")
	if err := json.Unmarshal([]byte(out), &answer); err != nil || answer.Status != "success" {
		c.t.Fatalf("cs fn invoke %s@prod printed %q (%v)", name, out, err)
	}
	return answer.Result.Body, answer.ID
}

// The path of a user who has only the `cs` binary, the address of Sous and an
// API key that the tenant's administrator created in Tikti: log in, create,
// publish, invoke, read the logs, promote and roll back. The session outlives
// its tokens and the Sous services.
func TestCLILogsInWithAnAPIKeyAndRunsTheFunctionLifecycle(t *testing.T) {
	in := install(t)
	c := newCLI(t, in)
	tenant := in.tenant
	key := c.file("keys/sous", stackEnv(t, "SOUS_STACK_LOGIN_CREDENTIAL")+"\n")

	c.refused("not logged in", "fn", "create", "anything")

	// What is not a key of this installation's "sous" client does not log in,
	// and leaves no session behind.
	c.refused("Tikti refused the API key", "auth", "login", "--api-url", in.control, "--credential-file", c.file("keys/wrong", "tk_not_a_key"))
	// A real key of the same tenant, but for codeQ: Tikti gives it a token and
	// Sous does not take it.
	c.refused("refused the token: CS_AUTHN_INVALID_TOKEN", "auth", "login", "--api-url", in.control,
		"--credential-file", c.file("keys/codeq", stackEnv(t, "SOUS_STACK_TENANT_CREDENTIAL")))
	c.refused(`the login is for tenant "`+tenant+`"`, "auth", "login", "--api-url", in.control, "--credential-file", key,
		"--tenant", stackEnv(t, "SOUS_STACK_OTHER_TENANT"))
	c.refused("not logged in", "auth", "whoami")

	// The CLI asks the control plane where Tikti is.
	if out := c.ok("auth", "login", "--api-url", in.control, "--credential-file", key); !strings.Contains(out, "(tenant "+tenant+")") {
		t.Fatalf("login printed %q", out)
	}
	who := c.ok("auth", "whoami")
	for _, want := range []string{"subject: apikey:", "tenant:  " + tenant, "cs:function:publish"} {
		if !strings.Contains(who, want) {
			t.Fatalf("whoami printed %q, without %q", who, want)
		}
	}
	// The key is not allowed everything: the action the stack leaves out of
	// the client is not among its roles.
	if strings.Contains(who, "cs:tenant:signing-key:rotate") {
		t.Fatalf("the key was granted an action outside the client's scopes: %q", who)
	}
	if info, err := os.Stat(c.sessionFile()); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("the session file has mode %v (%v), want 0600", info.Mode().Perm(), err)
	}

	name := fmt.Sprintf("cli_%d", time.Now().UnixNano())
	dir := filepath.Join(c.home, "fn")
	c.ok("fn", "init", dir)
	source := func(version int) {
		c.file("fn/function.js", fmt.Sprintf(`export default async function(event, ctx){
  cs.log.info("run of version %d");
  return { statusCode: 200, body: "v%d" };
}`, version, version))
	}
	publish := func() {
		t.Helper()
		var draft struct {
			ID string `json:"draft_id"`
		}
		out := c.ok("fn", "draft", "upload", "--path", dir, name)
		if err := json.Unmarshal([]byte(out), &draft); err != nil || draft.ID == "" {
			t.Fatalf("cs fn draft upload printed %q", out)
		}
		c.ok("fn", "publish", "--draft", draft.ID, "--alias", "prod", "--invoke-http-roles", "cs:function:invoke:api,cs:function:invoke:http", name)
	}
	c.ok("fn", "create", name)
	source(1)
	publish()
	body, first := c.invoke(name)
	if body != "v1" {
		t.Fatalf("the first version answered %q", body)
	}
	if logs := c.ok("fn", "logs", "--activation", first); !strings.Contains(logs, "run of version 1") {
		t.Fatalf("cs fn logs printed %q", logs)
	}
	source(2)
	publish()
	if body, _ := c.invoke(name); body != "v2" {
		t.Fatalf("after the second publication the alias answered %q", body)
	}
	c.ok("fn", "alias", "set", "--version", "1", name, "prod")
	if body, _ := c.invoke(name); body != "v1" {
		t.Fatalf("after the rollback the alias answered %q", body)
	}

	// Tokens of an API key last minutes. With a token that is past its time,
	// and that nobody would accept, the next command gets another one from
	// Tikti and stores it.
	session := c.session()
	credential := session["credential"]
	session["token"], session["token_expires_at"] = "expired", 1
	raw, _ := json.Marshal(session)
	c.file(strings.TrimPrefix(c.sessionFile(), c.home), string(raw))
	if body, _ := c.invoke(name); body != "v1" {
		t.Fatalf("with an expired token the alias answered %q", body)
	}
	renewed := c.session()
	expires, _ := renewed["token_expires_at"].(float64)
	if renewed["token"] == "expired" || int64(expires) <= time.Now().Unix() || renewed["credential"] != credential {
		t.Fatalf("the session was not renewed: token of %d chars, expires at %v", len(fmt.Sprint(renewed["token"])), renewed["token_expires_at"])
	}

	// The same token opens the HTTP gateway.
	in.token = strings.TrimSpace(c.ok("auth", "token"))
	in.wantAnswer(name, "v1")
	// It is a token of this tenant only.
	if status, _, answer := in.request(http.MethodGet, in.control+"/v1/tenants/"+stackEnv(t, "SOUS_STACK_OTHER_TENANT")+in.functionPath(name), nil, nil); status != http.StatusForbidden {
		t.Fatalf("a function of another tenant with the key's token: %d %s", status, answer)
	}

	// The session does not depend on anything the Sous services keep in memory.
	in.kill()
	in.start()
	if body, _ := c.invoke(name); body != "v1" {
		t.Fatalf("after the restart the alias answered %q", body)
	}

	c.ok("auth", "logout")
	c.refused("not logged in", "fn", "invoke", name+"@prod")
}
