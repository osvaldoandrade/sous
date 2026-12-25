// cs is the command line of Sous. It builds the CLI (internal/cli) from what
// the operating system gives the process, and runs it: `cs --help` lists the
// commands.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	goruntime "runtime"
	"syscall"
	"time"

	"golang.org/x/term"

	"github.com/osvaldoandrade/sous/internal/cli"
	"github.com/osvaldoandrade/sous/internal/cli/keychain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
	"github.com/osvaldoandrade/sous/internal/version"
)

func main() {
	// Ctrl-C ends the command that runs, as its context; cs logs --follow
	// then ends without an error.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := app().Run(ctx, os.Args[1:])
	stop()
	os.Exit(code)
}

// app is cs as this process runs it.
func app() cli.App {
	configDir, _ := os.UserConfigDir()
	return cli.App{
		Stdin:     os.Stdin,
		Stdout:    os.Stdout,
		Stderr:    os.Stderr,
		LookupEnv: os.LookupEnv,
		ConfigDir: configDir,
		HTTPClient: &http.Client{
			// Requests carry the token of the profile: they go only where the
			// profile says, and follow no redirect.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		Now:        time.Now,
		Version:    version.Get(),
		Runtimes:   runtimes,
		Stack:      stack,
		ReadSecret: readSecret,
		LookPath:   exec.LookPath,
		// The keychain of this system, for the profiles that ask for it.
		Keychain: keychain.New(goruntime.GOOS, keychain.Exec{}),
	}
}

// runtimes builds the runtimes that cs fn test runs functions on besides
// cs-js: cs-python and cs-wasm, wired as w says.
func runtimes(w runtime.Wiring) *runtime.Registry {
	return runtime.NewRegistry(append(runtime.Placeholders(), python.New(w), wasm.New(w))...)
}

var _ runtime.Assembler = runtimes

// readSecret asks for a secret on the terminal, without showing it. It
// reports false when standard input is not a terminal.
func readSecret(prompt string) ([]byte, bool, error) {
	fd := int(os.Stdin.Fd()) //nolint:gosec // G115: a file descriptor fits an int
	if !term.IsTerminal(fd) {
		return nil, false, nil
	}
	_, _ = fmt.Fprint(os.Stderr, prompt)
	secret, err := term.ReadPassword(fd)
	_, _ = fmt.Fprintln(os.Stderr)
	return secret, true, err
}
