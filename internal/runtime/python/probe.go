package python

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// Probe starts one interpreter that runs nothing, where and as the runner
// starts the interpreters of functions: in namespaces of its own when the
// runner isolates them (Wiring.IsolatePython) and the system has them, as
// the user of the program otherwise. An invoker calls it as it starts, so
// that a policy that refuses the namespaces shows before the first cs-python
// function fails on it.
//
// It returns nil once the interpreter ran. An error wraps exec.ErrNotFound
// when there is no python3 to start, and ErrIsolationUnavailable when the
// namespaces could not be made, saying what was refused; any other error is
// an interpreter that did not run for another reason. ctx bounds the wait.
func (r *Runner) Probe(ctx context.Context) error {
	python3, err := exec.LookPath(cmp.Or(r.python3Path, "python3"))
	if err != nil {
		// A path that names no file is not found either.
		if !errors.Is(err, exec.ErrNotFound) {
			err = fmt.Errorf("%w: %w", exec.ErrNotFound, err)
		}
		return fmt.Errorf("python3 is not on PATH: %w", err)
	}
	where, err := openPlace(r.isolate, r.scratch)
	if err != nil {
		return err
	}
	defer where.remove()
	//nolint:gosec // G204: python3 is the runner's own interpreter, and the script is a constant.
	cmd := exec.CommandContext(ctx, python3, "-I", "-S", "-c", "pass")
	cmd.Dir, cmd.Env = where.workDir(), childEnv(where.workDir())
	said := &tailBuffer{max: maxProbeOutput}
	cmd.Stdout, cmd.Stderr = said, said
	err = where.run(cmd, nil)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrIsolationUnavailable):
		return err
	}
	if out := strings.TrimSpace(string(said.buf)); out != "" {
		return fmt.Errorf("the interpreter did not run: %w: %s", err, out)
	}
	return fmt.Errorf("the interpreter did not run: %w", err)
}

// maxProbeOutput bounds what Probe keeps of what a failed interpreter wrote.
const maxProbeOutput = 1024
