package keychain

import (
	"context"
	"fmt"
	"strings"
)

// secretToolProgram is secret-tool of libsecret, found on the PATH.
const secretToolProgram = "secret-tool"

// maxSecretToolBytes is the most that secret-tool store reads of a password
// from standard input.
const maxSecretToolBytes = 8192

// secretToolInstall says where secret-tool comes from.
const secretToolInstall = " (it comes with libsecret: the package libsecret-tools on Debian and Ubuntu, libsecret on Fedora and Arch)"

// secretService is the keychain of the Secret Service of a Linux desktop
// (GNOME Keyring, KWallet), through secret-tool. secret-tool store reads the
// password from standard input when that is not a terminal, and lookup
// prints it on standard output; the attributes service and account name
// the item.
type secretService struct {
	run     Runner
	service string
}

func (secretService) name() string { return "the Secret Service" }

func (s secretService) where(account string) string {
	return "the Secret Service (secret-tool, service " + s.service + ", account " + account + ")"
}

func (s secretService) attributes(account string) []string {
	return []string{"service", s.service, "account", account}
}

func (s secretService) set(ctx context.Context, account, secret string) error {
	if len(secret) > maxSecretToolBytes {
		return fmt.Errorf("%d bytes, and secret-tool takes %d: %w", len(secret), maxSecretToolBytes, ErrTooLong)
	}
	args := append([]string{"store", "--label", "Sous CLI credential (" + account + ")"}, s.attributes(account)...)
	out, err := run(ctx, s.run, Command{Path: secretToolProgram, Args: args, Stdin: []byte(secret)}, secretToolInstall)
	if err != nil {
		return err
	}
	if out.ExitCode != 0 {
		return failed(secretToolProgram, out, secret)
	}
	return nil
}

// get looks the item up. secret-tool lookup exits 1 and prints nothing for
// an item that does not exist, and prints why for any other failure.
func (s secretService) get(ctx context.Context, account string) (string, bool, error) {
	out, err := run(ctx, s.run, Command{Path: secretToolProgram, Args: append([]string{"lookup"}, s.attributes(account)...)}, secretToolInstall)
	switch {
	case err != nil:
		return "", false, err
	case out.ExitCode == 1 && len(out.Stdout) == 0 && len(strings.TrimSpace(string(out.Stderr))) == 0:
		return "", false, nil
	case out.ExitCode != 0:
		return "", false, failed(secretToolProgram, out)
	}
	// secret-tool ends the secret with a newline on a terminal only; the
	// secrets of cs end with none.
	return strings.TrimSuffix(string(out.Stdout), "\n"), true, nil
}

// remove looks the item up first: secret-tool clear exits 0 whether or not
// it removed anything.
func (s secretService) remove(ctx context.Context, account string) (bool, error) {
	_, found, err := s.get(ctx, account)
	if err != nil || !found {
		return false, err
	}
	out, err := run(ctx, s.run, Command{Path: secretToolProgram, Args: append([]string{"clear"}, s.attributes(account)...)}, secretToolInstall)
	if err != nil {
		return false, err
	}
	if out.ExitCode != 0 {
		return false, failed(secretToolProgram, out)
	}
	return true, nil
}
