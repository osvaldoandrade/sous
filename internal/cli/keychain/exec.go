package keychain

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
)

// Exec runs the programs of the system with os/exec, in the environment of
// cs, which the Secret Service needs (DBUS_SESSION_BUS_ADDRESS). Standard
// input is the one of the command, never the terminal, so the programs read
// the secret from there.
type Exec struct{}

// Run runs c, and stops it when ctx ends.
func (Exec) Run(ctx context.Context, c Command) (Output, error) {
	cmd := exec.CommandContext(ctx, c.Path, c.Args...) //nolint:gosec // G204: the programs and arguments are those of the keychain tools of this package
	cmd.Stdin = bytes.NewReader(c.Stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	out := Output{Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}
	if ctx.Err() != nil {
		return out, ctx.Err()
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		out.ExitCode = exit.ExitCode()
		return out, nil
	}
	return out, err
}
