package keychain

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Exec gives a program its standard input, and returns what it printed and
// its exit status; only a program that cannot run is an error. The program
// is a shell, not a keychain.
func TestExecRunsAProgram(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh on this system")
	}
	out, err := Exec{}.Run(context.Background(), Command{Path: sh, Args: []string{"-c", "cat; printf oops >&2; exit 3"}, Stdin: []byte("the input")})
	if err != nil || string(out.Stdout) != "the input" || string(out.Stderr) != "oops" || out.ExitCode != 3 {
		t.Fatalf("got %+v %v", out, err)
	}
	if _, err := (Exec{}).Run(context.Background(), Command{Path: "/nonexistent/program"}); err == nil {
		t.Fatal("a program that does not exist ran")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (Exec{}).Run(ctx, Command{Path: sh, Args: []string{"-c", "sleep 5"}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("a program of an ended context: %v", err)
	}
}

// The real keychain of this machine, with an item of its own service that
// the test removes: SOUS_TEST_REAL_KEYCHAIN=1 go test ./internal/cli/keychain
// -run TestTheRealKeychain. No other test touches a keychain.
func TestTheRealKeychain(t *testing.T) {
	if os.Getenv("SOUS_TEST_REAL_KEYCHAIN") != "1" {
		t.Skip("set SOUS_TEST_REAL_KEYCHAIN=1 to use the keychain of this machine")
	}
	ctx := context.Background()
	k := newKeychain(runtime.GOOS, Exec{}, "sous-test")
	account := fmt.Sprintf("test-%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = k.Delete(context.Background(), account) })
	// As long as a credential with an access token of Tikti.
	value := `{"api_key":"tk_test value","token":"` + strings.Repeat("t", 1500) + `","token_expires_at":1797559819}`
	if err := k.Set(ctx, account, value); err != nil {
		t.Fatal(err)
	}
	if got, found, err := k.Get(ctx, account); got != value || !found || err != nil {
		t.Fatalf("got %d bytes, %v, %v", len(got), found, err)
	}
	if err := k.Set(ctx, account, "second"); err != nil {
		t.Fatal(err)
	}
	if removed, err := k.Delete(ctx, account); !removed || err != nil {
		t.Fatalf("delete: %v %v", removed, err)
	}
	if _, found, err := k.Get(ctx, account); found || err != nil {
		t.Fatalf("after the delete: %v %v", found, err)
	}
}
