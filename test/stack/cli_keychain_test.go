//go:build stack

package stack

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// A profile of the keychain store keeps its credential in the Secret
// Service of the session, and no file of cs holds it; it moves to the file
// and back, and logout removes the item. The test writes to the keychain of
// the machine, so it runs only when SOUS_TEST_REAL_KEYCHAIN=1, on Linux,
// where the profile directory and the keychain are apart: macOS finds its
// keychain from the home directory, which the CLI of the stack replaces.
func TestCLIKeepsTheCredentialInTheKeychain(t *testing.T) {
	if os.Getenv("SOUS_TEST_REAL_KEYCHAIN") != "1" || runtime.GOOS != "linux" {
		t.Skip("set SOUS_TEST_REAL_KEYCHAIN=1 on Linux, with a Secret Service and secret-tool, to use the keychain of this machine")
	}
	in := install(t)
	c := newCLI(t, in)
	// secret-tool reaches the Secret Service through the bus of the session.
	c.env = []string{"DBUS_SESSION_BUS_ADDRESS=" + os.Getenv("DBUS_SESSION_BUS_ADDRESS")}
	keyValue := stackEnv(t, "SOUS_STACK_LOGIN_CREDENTIAL")
	key := c.file("keys/sous", keyValue)
	// A profile of its own, so that no item of the developer's is touched.
	name := fmt.Sprintf("stack-%d", time.Now().UnixNano())
	t.Cleanup(func() { c.run("auth", "logout", "--profile", name) })
	login := func(store string) string {
		return c.ok("auth", "login", "--profile", name, "--api-url", in.control, "--credential-file", key, "--credential-store", store)
	}
	item := func() (string, bool) {
		out, err := exec.Command("secret-tool", "lookup", "service", "sous", "account", name).Output()
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 1 {
			return "", false
		}
		if err != nil {
			t.Fatalf("secret-tool lookup: %v", err)
		}
		return string(out), true
	}

	if out := login("keychain"); !strings.Contains(out, "the Secret Service (secret-tool, service sous, account "+name+")") {
		t.Fatalf("login printed %q", out)
	}
	if secret, ok := item(); !ok || !strings.Contains(secret, keyValue) {
		t.Fatal("the Secret Service holds no credential of the profile")
	}
	if raw, err := os.ReadFile(c.configFile("config.json")); err != nil || !strings.Contains(string(raw), `"credential_store": "keychain"`) || strings.Contains(string(raw), keyValue) {
		t.Fatalf("config.json: %s %v", raw, err)
	}
	if paths := credentialFiles(t, c); len(paths) != 0 {
		t.Fatalf("cs wrote %v", paths)
	}
	var who struct {
		Tenant          string `json:"tenant"`
		CredentialStore string `json:"credential_store"`
	}
	c.json(&who, "auth", "whoami", "--profile", name)
	if who.Tenant != in.tenant || who.CredentialStore != "keychain" {
		t.Fatalf("whoami printed %+v", who)
	}

	// To the file and back.
	login("file")
	if _, ok := item(); ok {
		t.Fatal("the move to the file left the item")
	}
	if raw, err := os.ReadFile(c.configFile("credentials.json")); err != nil || !strings.Contains(string(raw), keyValue) {
		t.Fatalf("credentials.json: %v", err)
	}
	login("keychain")
	if paths := credentialFiles(t, c); len(paths) != 0 {
		t.Fatalf("the move to the keychain left %v", paths)
	}

	c.ok("auth", "logout", "--profile", name)
	if _, ok := item(); ok {
		t.Fatal("logout left the item")
	}
	c.refused("not logged in", "auth", "whoami", "--profile", name)
}

// credentialFiles returns credentials.json of the profiles of c, when it
// exists: on Linux, under XDG_CONFIG_HOME, which c sets in its home.
func credentialFiles(t *testing.T, c *cli) []string {
	t.Helper()
	path := filepath.Join(c.home, ".config", "sous", "credentials.json")
	if _, err := os.Stat(path); err != nil {
		return nil
	}
	return []string{path}
}
