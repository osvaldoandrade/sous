package python

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// ErrIsolationUnavailable is why an interpreter that is to run in namespaces
// of its own did not run: this system, or the policy of the container the
// server runs in, does not let the runner create them. The function fails
// with ErrorTypeIsolationUnavailable instead of running unisolated.
var ErrIsolationUnavailable = errors.New("cs-python cannot run the interpreter in namespaces of its own on this invoker")

// ErrorTypeIsolationUnavailable is the error type of an invocation that
// failed with ErrIsolationUnavailable.
const ErrorTypeIsolationUnavailable = "IsolationUnavailable"

// What an interpreter closed off in namespaces of its own sees of itself.
const (
	// sandboxWork is where its scratch directory is.
	sandboxWork = "/work"
	// sandboxID is the user and group it runs as, in its user namespace.
	sandboxID = 1000
)

// place is where one interpreter runs: the directory the bundle is written
// to, and how the interpreter is started there.
type place interface {
	// scratch is the directory, on this host, that the bundle is written to.
	scratch() string
	// workDir is that directory as the interpreter sees it: its working
	// directory and TMPDIR.
	workDir() string
	// run runs cmd, an interpreter command built for workDir, and returns
	// as exec.Cmd.Run does. It tells c, when it is not nil, that the process
	// runs once it holds the descriptors cmd passes on, so that the caller
	// can let go of its copies, and collects it through c (child.reap). An
	// error that wraps ErrIsolationUnavailable means the interpreter did not
	// start.
	run(cmd *exec.Cmd, c *child) error
	// remove deletes what the run left behind.
	remove()
}

// sharedPlace runs the interpreter as the user of the server, with the view
// of the system the server has.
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

func (p *sharedPlace) scratch() string { return p.dir }
func (p *sharedPlace) workDir() string { return p.dir }

// run runs the interpreter tied to the thread that starts it (see
// runTiedToParent).
func (p *sharedPlace) run(cmd *exec.Cmd, c *child) error {
	return runTiedToParent(cmd, c)
}

// collect waits for cmd, which runs as c, to end, and collects it: what
// exec.Cmd.Wait does, once nobody reads the processor time of the process any
// more.
func collect(cmd *exec.Cmd, c *child) error {
	if c == nil {
		// Nobody holds the process number.
		return cmd.Wait()
	}
	if !c.meter.complete() {
		// Its end cannot be awaited apart, or there is no clock to read:
		// the number is taken away now, before the process is collected.
		c.letGo()
		return cmd.Wait()
	}
	return c.reap(func() error { return c.meter.awaitEnd(cmd.Process.Pid) }, cmd.Wait)
}

// remove deletes the scratch directory. The activation has its outcome by
// then, so a failure to remove it is not reported.
func (p *sharedPlace) remove() { _ = os.RemoveAll(p.dir) }

// visiblePaths are the paths of the host that python3 needs to start: the
// directories of the system that hold programs and their libraries, the
// cache and the time zone of the dynamic linker and the C library, and the
// installation the interpreter at python3 comes from when it is elsewhere.
func visiblePaths(python3 string) []string {
	paths := []string{"/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/libx32", "/etc/ld.so.cache", "/etc/localtime"}
	interpreters := []string{python3}
	if resolved, err := filepath.EvalSymlinks(python3); err == nil {
		interpreters = append(interpreters, resolved)
	}
	for _, path := range interpreters {
		// <prefix>/bin/python3, with its library under <prefix>/lib.
		prefix := filepath.Dir(filepath.Dir(path))
		if prefix != "/" && !under(prefix, paths) {
			paths = append(paths, prefix)
		}
	}
	return paths
}

// under reports whether path is one of dirs or lies in one of them.
func under(path string, dirs []string) bool {
	for _, dir := range dirs {
		if path == dir || strings.HasPrefix(path, dir+"/") {
			return true
		}
	}
	return false
}
