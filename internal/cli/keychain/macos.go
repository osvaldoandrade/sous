package keychain

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
)

// securityPath is the program of the macOS keychain. It is named by its
// path, which macOS has on every machine, so that no program of the PATH
// stands in for it.
const securityPath = "/usr/bin/security"

// The exit status of security for an item that does not exist
// (errSecItemNotFound).
const securityNotFound = 44

// maxLine is the longest line, with its newline, that security -i takes as
// one command. It cuts a longer one, and runs the rest as another command,
// with no keychain named: security of macOS 26.5 took 4097 bytes whole, and
// cut 4100. go-keyring holds its lines to the same bound.
const maxLine = 4096

// macOS is the keychain of macOS, through /usr/bin/security.
//
// security takes the password of an item in an argument, -w, or asks for
// it on the terminal when -w ends the command; the terminal is not standard
// input, and its prompt keeps 128 bytes. So cs runs security -i, which
// reads commands from standard input, and writes the command there: the
// arguments of the process are "security -i" alone. The secret travels in
// base64, which needs no quoting and comes back from find-generic-password
// as it went in.
type macOS struct {
	run     Runner
	service string
}

func (macOS) name() string { return "the macOS keychain" }

func (m macOS) where(account string) string {
	return "the macOS keychain (service " + m.service + ", account " + account + ")"
}

func (m macOS) set(ctx context.Context, account, secret string) error {
	if !plainAccount(account) {
		return fmt.Errorf("%q: use letters, digits, and . _ @ + - after the first: %w", account, ErrAccount)
	}
	encoded := base64.StdEncoding.EncodeToString([]byte(secret))
	line := "add-generic-password -U -s " + m.service + " -a " + account + " -w " + encoded + "\n"
	if len(line) > maxLine {
		return fmt.Errorf("%d bytes, and security takes about %d: %w", len(secret), (maxLine-len(line)+len(encoded))*3/4, ErrTooLong)
	}
	out, err := run(ctx, m.run, Command{Path: securityPath, Args: []string{"-i"}, Stdin: []byte(line)}, "")
	if err != nil {
		return err
	}
	if out.ExitCode != 0 {
		return failed("security", out, secret, encoded)
	}
	return nil
}

func (m macOS) get(ctx context.Context, account string) (string, bool, error) {
	out, err := run(ctx, m.run, Command{Path: securityPath, Args: []string{"find-generic-password", "-s", m.service, "-a", account, "-w"}}, "")
	switch {
	case err != nil:
		return "", false, err
	case out.ExitCode == securityNotFound:
		return "", false, nil
	case out.ExitCode != 0:
		return "", false, failed("security", out)
	}
	secret, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(out.Stdout)))
	if err != nil {
		return "", false, fmt.Errorf("%s: %w", m.where(account), ErrForeignItem)
	}
	return string(secret), true, nil
}

func (m macOS) remove(ctx context.Context, account string) (bool, error) {
	out, err := run(ctx, m.run, Command{Path: securityPath, Args: []string{"delete-generic-password", "-s", m.service, "-a", account}}, "")
	switch {
	case err != nil:
		return false, err
	case out.ExitCode == securityNotFound:
		return false, nil
	case out.ExitCode != 0:
		return false, failed("security", out)
	}
	return true, nil
}

// plainAccount reports whether account is a word that security -i reads as
// one argument, as it is: letters, digits, and . _ @ + - after the first.
func plainAccount(account string) bool {
	if account == "" || len(account) > 128 {
		return false
	}
	for i, r := range account {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case i > 0 && strings.ContainsRune("._@+-", r):
		default:
			return false
		}
	}
	return true
}
