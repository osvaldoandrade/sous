// Package keychain keeps secrets in the keychain of the system, through the
// program the system has for it: security on macOS, and secret-tool of
// libsecret, which speaks to the Secret Service (GNOME Keyring, KWallet), on
// Linux. Other systems have none that cs uses.
//
// A secret never travels in the arguments of a program, which any user of
// the machine reads with ps: it goes to the program on its standard input,
// and comes back on its standard output. The programs run through a Runner,
// so that tests give one of their own and no test touches a real keychain.
package keychain

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os/exec"
	"strings"
)

// Service is the service of the items of cs; the account of an item is the
// name of a profile.
const Service = "sous"

// Command is a program to run: its path, its arguments and its standard
// input.
type Command struct {
	Path string
	Args []string
	// Stdin is the standard input of the program, where a secret goes.
	Stdin []byte
}

// Output is what a program printed, and its exit status.
type Output struct {
	Stdout, Stderr []byte
	ExitCode       int
}

// Runner runs the programs of the system. Run fails only when the program
// could not run or ctx ended: a program that exits with a status other than
// 0 is an Output.
type Runner interface {
	Run(ctx context.Context, c Command) (Output, error)
}

// The errors of a keychain, besides those of its program.
var (
	// ErrUnsupported is a system without a keychain that cs uses.
	ErrUnsupported = errors.New("cs has no keychain on this system")
	// ErrNoTool is a system without the program of its keychain.
	ErrNoTool = errors.New("the program of the keychain is not installed")
	// ErrTooLong is a secret longer than the program of the keychain takes
	// whole.
	ErrTooLong = errors.New("the secret is too long for the keychain")
	// ErrAccount is an account the program of the keychain cannot be given
	// safely.
	ErrAccount = errors.New("the account cannot name an item of the keychain")
	// ErrNotKept is a secret that the keychain did not keep as it was given.
	ErrNotKept = errors.New("the keychain did not keep the secret it was given")
	// ErrForeignItem is an item of the service that cs did not write.
	ErrForeignItem = errors.New("the item of the keychain is not one cs wrote")
)

// ToolError is a program of the keychain that failed: its exit status and
// what it printed on standard error, without the secret.
type ToolError struct {
	Program  string
	ExitCode int
	Message  string
}

func (e *ToolError) Error() string {
	return fmt.Sprintf("%s exited %d: %s", e.Program, e.ExitCode, e.Message)
}

// tool is the program of the keychain of a system.
type tool interface {
	name() string
	where(account string) string
	get(ctx context.Context, account string) (string, bool, error)
	set(ctx context.Context, account, secret string) error
	remove(ctx context.Context, account string) (bool, error)
}

// Keychain keeps the secrets of the accounts of Service in the keychain of
// a system.
type Keychain struct {
	tool tool
}

// New returns the keychain of the system goos (runtime.GOOS), whose program
// run runs.
func New(goos string, run Runner) *Keychain {
	return newKeychain(goos, run, Service)
}

func newKeychain(goos string, run Runner, service string) *Keychain {
	switch goos {
	case "darwin":
		return &Keychain{tool: macOS{run: run, service: service}}
	case "linux":
		return &Keychain{tool: secretService{run: run, service: service}}
	default:
		return &Keychain{tool: unsupported{goos: goos}}
	}
}

// Name names the keychain in messages, such as "the macOS keychain".
func (k *Keychain) Name() string { return k.tool.name() }

// Where names the item of account in messages.
func (k *Keychain) Where(account string) string { return k.tool.where(account) }

// Get returns the secret of account, and whether there is one.
func (k *Keychain) Get(ctx context.Context, account string) (string, bool, error) {
	return k.tool.get(ctx, account)
}

// Set stores secret as the one of account, replacing the one it had, and
// reads it back: a keychain that kept anything else has nothing left.
func (k *Keychain) Set(ctx context.Context, account, secret string) error {
	if err := k.tool.set(ctx, account, secret); err != nil {
		return err
	}
	got, found, err := k.tool.get(ctx, account)
	if err != nil && !errors.Is(err, ErrForeignItem) {
		return err
	}
	if err != nil || !found || got != secret {
		// A wrong secret is worse than none.
		_, _ = k.tool.remove(ctx, account)
		return fmt.Errorf("%s did not keep the secret of account %s whole: %w", k.tool.name(), account, ErrNotKept)
	}
	return nil
}

// Delete removes the secret of account, and reports whether there was one.
func (k *Keychain) Delete(ctx context.Context, account string) (bool, error) {
	return k.tool.remove(ctx, account)
}

// run runs c with r, and turns a program that could not run into an error
// that says so.
func run(ctx context.Context, r Runner, c Command, install string) (Output, error) {
	if r == nil {
		return Output{}, fmt.Errorf("%w: cs runs no program here", ErrNoTool)
	}
	out, err := r.Run(ctx, c)
	switch {
	case errors.Is(err, exec.ErrNotFound) || errors.Is(err, fs.ErrNotExist):
		return out, fmt.Errorf("%s is not installed%s: %w", c.Path, install, ErrNoTool)
	case err != nil:
		return out, fmt.Errorf("could not run %s: %w", c.Path, err)
	}
	return out, nil
}

// failed is the error of a program that exited with a status other than 0,
// with what it printed on standard error, in which no form of the secret
// is left.
func failed(program string, out Output, secrets ...string) error {
	message := strings.TrimSpace(string(out.Stderr))
	for _, s := range secrets {
		message = redact(message, s)
	}
	if message == "" {
		message = "it printed nothing"
	}
	return &ToolError{Program: program, ExitCode: out.ExitCode, Message: message}
}

// redact replaces in text every run of at least eight bytes of secret.
func redact(text, secret string) string {
	const shortest = 8
	if secret == "" {
		return text
	}
	if len(secret) < shortest {
		return strings.ReplaceAll(text, secret, "[secret]")
	}
	var b strings.Builder
	for i := 0; i < len(text); {
		n := commonRun(text[i:], secret)
		if n >= shortest {
			b.WriteString("[secret]")
			i += n
			continue
		}
		b.WriteByte(text[i])
		i++
	}
	return b.String()
}

// commonRun is the length of the longest prefix of text found in secret.
func commonRun(text, secret string) int {
	lo, hi := 0, len(text)
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if strings.Contains(secret, text[:mid]) {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}

// unsupported is a system without a keychain that cs uses.
type unsupported struct{ goos string }

func (unsupported) name() string { return "the system keychain" }

func (u unsupported) where(string) string {
	return "the system keychain (cs uses none on " + u.goos + ")"
}

func (u unsupported) err() error { return fmt.Errorf("%w (%s)", ErrUnsupported, u.goos) }

func (u unsupported) get(context.Context, string) (string, bool, error) { return "", false, u.err() }
func (u unsupported) set(context.Context, string, string) error         { return u.err() }
func (u unsupported) remove(context.Context, string) (bool, error)      { return false, u.err() }
