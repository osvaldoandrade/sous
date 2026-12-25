//go:build linux

package python

import (
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"syscall"

	"golang.org/x/sys/unix"
)

// An isolated interpreter runs in Linux namespaces of its own: a user
// namespace, in which it is an unprivileged user; a process namespace, in
// which it is the first process and sees no other; a mount namespace, whose
// root holds only what python3 needs to start, read-only, and the scratch
// directory of the activation, which is a tmpfs of that namespace, held to a
// quota; a network namespace with nothing in it but a loopback of its own; and
// an IPC and a host-name namespace of its own.
//
// Go starts a process in new namespaces, but runs no code of the caller in
// it before the program it starts: someone has to build the root of the
// interpreter in its mount namespace. That is the program of the server
// itself, started again with envSandbox in its environment; it calls
// RunIfSandbox first thing, builds the root, and becomes the interpreter
// (sandbox_setup_linux.go). It tells the runner how that went on a pipe of
// its own (the status pipe): statusReady once it runs, then why it could not
// go on, if it could not. A start that went well closes the pipe without
// more, as the interpreter replaces the program.
const (
	// envSandbox holds the sandboxSpec of the process it is set for.
	envSandbox = "SOUS_PYTHON_SANDBOX"
	// statusReady is the first byte of the status pipe.
	statusReady = 'R'
	// nobody is the user and group an interpreter runs as, outside its
	// namespaces, when the server runs as root.
	nobody = 65534
	// selfExe starts the program of the server again. It needs no search
	// permission on the directories the program is in, which the user an
	// interpreter runs as may not have.
	selfExe = "/proc/self/exe"
	// maxReport bounds what the runner reads from the status pipe.
	maxReport = 4096
)

// sandboxSpec is what the sandbox is built from.
type sandboxSpec struct {
	// Root is an empty directory, on the host, that the root of the
	// interpreter is built on.
	Root string `json:"root"`
	// Work is the directory, on the host, that holds the files the
	// interpreter starts with. The sandbox copies them into its scratch
	// directory, which the interpreter sees as sandboxWork, and as /tmp.
	Work string `json:"work"`
	// Quota is how many bytes the scratch directory may hold besides those
	// files.
	Quota int64 `json:"quota"`
	// Visible are the paths of the host the interpreter sees, read-only,
	// where they are on the host.
	Visible []string `json:"visible"`
	// StatusFD is the descriptor of the status pipe.
	StatusFD int `json:"status_fd"`
	// MapTo, when set, is who the user and the group of the sandbox are
	// outside its namespaces, which the sandbox maps itself. Nil when the
	// runner mapped them before the sandbox started.
	MapTo *outerIDs `json:"map_to,omitempty"`
}

// outerIDs are a user and a group outside the namespaces of a sandbox.
type outerIDs struct {
	UID int `json:"uid"`
	GID int `json:"gid"`
}

// openPlace makes the place of one interpreter, whose scratch directory may
// hold quota bytes besides the files the interpreter starts with: closed off
// in namespaces of its own when isolate says so, or the user of the server
// otherwise.
func openPlace(isolate bool, quota int64) (place, error) {
	if !isolate {
		return newSharedPlace(quota)
	}
	return newSandboxPlace(quota)
}

// sandboxPlace is the place of an interpreter closed off in namespaces of its
// own.
type sandboxPlace struct {
	// base holds root and work, and goes when the activation ends. The
	// runner writes the files the interpreter starts with to work; what the
	// function writes stays in the sandbox.
	base, root, work string
	// uid and gid are who the interpreter is outside its namespaces.
	uid, gid int
	// quota is how many bytes the scratch directory of the sandbox may hold
	// besides the files of work.
	quota int64
}

// newSandboxPlace makes the directories of a sandbox whose scratch directory
// may hold quota bytes besides the files the interpreter starts with. The
// interpreter is the user of the server outside its namespaces, unless the
// server runs as root: then it is nobody, so that nothing of a function ever
// runs as root.
func newSandboxPlace(quota int64) (*sandboxPlace, error) {
	base, err := os.MkdirTemp("", "cs-py-")
	if err != nil {
		return nil, err
	}
	p := &sandboxPlace{
		base: base, root: filepath.Join(base, "root"), work: filepath.Join(base, "work"),
		uid: os.Getuid(), gid: os.Getgid(), quota: quota,
	}
	if os.Geteuid() == 0 {
		p.uid, p.gid = nobody, nobody
	}
	for _, dir := range []string{p.root, p.work} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			p.remove()
			return nil, err
		}
	}
	return p, nil
}

func (p *sandboxPlace) scratch() string { return p.work }
func (p *sandboxPlace) workDir() string { return sandboxWork }
func (p *sandboxPlace) remove()         { _ = os.RemoveAll(p.base) }

// begin has nothing to note: the sandbox counts the files of work itself,
// as it copies them (mountScratch).
func (p *sandboxPlace) begin() {}

// withinQuota is true: the system holds the scratch directory of a sandbox
// to its quota, at every write.
func (p *sandboxPlace) withinQuota() bool { return true }

// run starts cmd in the sandbox and waits for it. c is told once the sandbox
// runs, as the process that becomes the interpreter.
func (p *sandboxPlace) run(cmd *exec.Cmd, c *child) error {
	if err := p.handOver(); err != nil {
		return fmt.Errorf("%w: handing the scratch directory over: %w", ErrIsolationUnavailable, err)
	}
	status, report, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrIsolationUnavailable, err)
	}
	if err := p.confine(cmd, report); err != nil {
		_ = status.Close()
		_ = report.Close()
		return fmt.Errorf("%w: %w", ErrIsolationUnavailable, err)
	}
	return runConfined(cmd, status, report, c)
}

// handOver gives the directories of the sandbox to the user the interpreter
// runs as, when that is not the user of the server.
func (p *sandboxPlace) handOver() error {
	if p.uid == os.Getuid() && p.gid == os.Getgid() {
		return nil
	}
	base, err := os.OpenRoot(p.base)
	if err != nil {
		return err
	}
	defer func() { _ = base.Close() }()
	return fs.WalkDir(base.FS(), ".", func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return base.Lchown(path, p.uid, p.gid)
	})
}

// confine makes cmd, an interpreter command built for sandboxWork, start the
// program of the server in new namespaces, to build the sandbox and run the
// interpreter in it. The descriptors cmd passes on keep their numbers; the
// status pipe, report, comes after them.
func (p *sandboxPlace) confine(cmd *exec.Cmd, report *os.File) error {
	spec := sandboxSpec{
		Root:     p.root,
		Work:     p.work,
		Quota:    p.quota,
		Visible:  visiblePaths(cmd.Path),
		StatusFD: 3 + len(cmd.ExtraFiles),
	}
	attr := &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS | syscall.CLONE_NEWPID |
			syscall.CLONE_NEWNET | syscall.CLONE_NEWIPC | syscall.CLONE_NEWUTS,
		// What builds the sandbox mounts, and nothing else; the interpreter
		// starts without it (see becomeInterpreter).
		AmbientCaps: []uintptr{unix.CAP_SYS_ADMIN},
	}
	if os.Geteuid() == 0 {
		// Root maps the sandbox to nobody before it starts, and drops its
		// groups for it.
		attr.UidMappings = []syscall.SysProcIDMap{{ContainerID: sandboxID, HostID: p.uid, Size: 1}}
		attr.GidMappings = []syscall.SysProcIDMap{{ContainerID: sandboxID, HostID: p.gid, Size: 1}}
		attr.GidMappingsEnableSetgroups = true
		attr.Credential = &syscall.Credential{Uid: sandboxID, Gid: sandboxID}
	} else {
		// Any other user may map only itself, and keeps its groups,
		// unmapped. The sandbox does that once it runs: until then it is a
		// copy of the process that started it, whose files under /proc
		// that process may not write when it is closed to the other
		// processes of its user, as a function's process is.
		spec.MapTo = &outerIDs{UID: p.uid, GID: p.gid}
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	cmd.Args = append([]string{selfExe, cmd.Path}, cmd.Args[1:]...)
	cmd.Path = selfExe
	cmd.Dir = p.work
	cmd.Env = append(slices.Clip(cmd.Env), envSandbox+"="+string(raw))
	cmd.ExtraFiles = append(slices.Clip(cmd.ExtraFiles), report)
	cmd.SysProcAttr = attr
	return nil
}

// runConfined runs cmd, which confine made, and waits for it, and tells c
// once the sandbox holds the descriptors cmd passes on. The system
// ends the sandbox, and the interpreter it became, when the thread that
// starts it ends; the sandbox asks for that itself, since Go's own way of
// asking for it does not work across a process namespace. That thread is
// held for as long as the interpreter runs.
func runConfined(cmd *exec.Cmd, status, report *os.File, c *child) error {
	defer func() { _ = status.Close() }()
	goruntime.LockOSThread()
	defer goruntime.UnlockOSThread()
	err := cmd.Start()
	_ = report.Close()
	if err != nil {
		return fmt.Errorf("%w: starting the sandbox: %w", ErrIsolationUnavailable, err)
	}
	c.runs(cmd.Process.Pid)
	said, _ := io.ReadAll(io.LimitReader(status, maxReport))
	if len(said) == 1 && said[0] == statusReady {
		return collect(cmd, c)
	}
	_ = cmd.Process.Kill()
	waitErr := collect(cmd, c)
	switch {
	case len(said) == 0:
		// Ended before it said anything: it was stopped, as at the
		// deadline, or the program did not set up sandboxes.
		return fmt.Errorf("%w: the sandbox did not start (%w); a program that runs cs-python functions isolated calls python.RunIfSandbox first thing", ErrIsolationUnavailable, waitErr)
	case said[0] != statusReady:
		return fmt.Errorf("%w: the sandbox did not start: %q", ErrIsolationUnavailable, said)
	}
	return fmt.Errorf("%w: %s", ErrIsolationUnavailable, said[1:])
}
