package python

import (
	"os"
	"os/exec"
)

// sharedPlace is where an interpreter runs: a scratch directory of its own,
// as the user of the server, with the view of the system the server has.
type sharedPlace struct{ dir string }

// newSharedPlace makes the scratch directory of an interpreter that runs as
// the user of the server. Every activation gets a fresh one, so that two
// activations never share their bytes.
func newSharedPlace() (*sharedPlace, error) {
	dir, err := os.MkdirTemp("", "cs-py-")
	if err != nil {
		return nil, err
	}
	return &sharedPlace{dir: dir}, nil
}

// scratch is the directory, on this host, that the bundle is written to.
func (p *sharedPlace) scratch() string { return p.dir }

// workDir is that directory as the interpreter sees it: its working
// directory and TMPDIR.
func (p *sharedPlace) workDir() string { return p.dir }

// run runs the interpreter tied to the thread that starts it (see
// runTiedToParent).
func (p *sharedPlace) run(cmd *exec.Cmd) error { return runTiedToParent(cmd) }

// remove deletes the scratch directory. The activation has its outcome by
// then, so a failure to remove it is not reported.
func (p *sharedPlace) remove() { _ = os.RemoveAll(p.dir) }
