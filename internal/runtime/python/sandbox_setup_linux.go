//go:build linux

package python

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// RunIfSandbox makes the calling process build the sandbox of a cs-python
// interpreter and become that interpreter, when the runner started it to do
// that (see sandbox_linux.go). In any other process it returns at once. A
// program whose runtimes run cs-python functions isolated calls it first
// thing in main, before anything else starts.
func RunIfSandbox() {
	spec, ok := os.LookupEnv(envSandbox)
	if !ok {
		return
	}
	enterSandbox(spec)
	os.Exit(1)
}

// enterSandbox builds the sandbox spec describes and becomes the interpreter
// in it. It returns only when that failed, having told the runner why when
// the runner can still hear it.
func enterSandbox(raw string) {
	// Everything from here to the start of the interpreter applies to the
	// thread that does it, which is the one the interpreter runs on.
	goruntime.LockOSThread()
	var spec sandboxSpec
	if err := json.Unmarshal([]byte(raw), &spec); err != nil || spec.StatusFD < 3 {
		fmt.Fprintf(os.Stderr, "python: %s is set, which makes this program build the sandbox of a cs-python interpreter, and no runner started it\n", envSandbox)
		return
	}
	status := os.NewFile(uintptr(spec.StatusFD), "sandbox-status")
	syscall.CloseOnExec(spec.StatusFD)
	// The system ends the sandbox, and the interpreter it becomes, when the
	// thread that started it ends. The runner is still there if it can hear
	// from the sandbox after that: from then on its end ends the sandbox.
	if err := unix.Prctl(unix.PR_SET_PDEATHSIG, uintptr(unix.SIGKILL), 0, 0, 0); err != nil {
		return
	}
	if _, err := status.Write([]byte{statusReady}); err != nil {
		return
	}
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, envSandbox+"=") })
	err := buildSandbox(spec)
	if err == nil {
		err = becomeInterpreter(os.Args[1:], env)
	}
	_, _ = status.WriteString(err.Error())
}

// buildSandbox builds the root of the interpreter on spec.Root, with its
// scratch directory in it, makes it the root of this mount namespace, and
// moves into the scratch directory. Only the mount namespace of this process
// sees any of it.
func buildSandbox(spec sandboxSpec) error {
	if spec.MapTo != nil {
		if err := mapIDs(*spec.MapTo); err != nil {
			return err
		}
	}
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		return fmt.Errorf("making the mounts private: %w", err)
	}
	root := spec.Root
	if err := unix.Mount("tmpfs", root, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "mode=0755,size=1m"); err != nil {
		return fmt.Errorf("mounting the root: %w", err)
	}
	for _, path := range spec.Visible {
		if err := showReadOnly(root, path); err != nil {
			return fmt.Errorf("showing %s: %w", path, err)
		}
	}
	if err := showDevices(root); err != nil {
		return err
	}
	// The scratch directory, which is also the interpreter's /tmp: one
	// directory under two names, with one quota.
	work, tmp := filepath.Join(root, sandboxWork), filepath.Join(root, "tmp")
	if err := mountScratch(spec.Work, work, quotaOf(spec.Quota)); err != nil {
		return err
	}
	if err := os.Mkdir(tmp, 0o750); err != nil {
		return err
	}
	if err := bind(work, tmp, scratchFlags); err != nil {
		return fmt.Errorf("showing the scratch directory as /tmp: %w", err)
	}
	if err := showProc(root); err != nil {
		return err
	}
	if err := unix.Sethostname([]byte("cs-python")); err != nil {
		return fmt.Errorf("naming the host: %w", err)
	}
	return enterRoot(root)
}

// scratchFlags are the flags of the mounts of the scratch directory: nothing
// in it can be run as a program or loaded as a library, none of its files is
// a device, and none lends the privileges of its owner.
const scratchFlags = unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC

// mountScratch mounts the scratch directory of the interpreter on target and
// copies into it the files the runner wrote to from, which the interpreter
// starts with. It is a tmpfs of this mount namespace, which the user of the
// sandbox owns. It holds those files and quota besides, in bytes and in
// entries: the system refuses the write that would pass either, with ENOSPC,
// for as long as the interpreter lives. What is written there is memory of
// the sandbox, not a file of the host, and goes with the interpreter.
func mountScratch(from, target string, quota usage) error {
	// A size of 0 would be no limit at all.
	if quota.bytes <= 0 || quota.entries <= 0 {
		return errors.New("the scratch directory has no quota")
	}
	held, err := holds(from)
	if err != nil {
		return fmt.Errorf("measuring the files the interpreter starts with: %w", err)
	}
	if err := os.Mkdir(target, 0o750); err != nil {
		return err
	}
	// The root of a tmpfs is one of its entries.
	most := held.plus(quota).plus(usage{entries: 1})
	options := fmt.Sprintf("mode=0700,size=%d,nr_inodes=%d", most.bytes, most.entries)
	if err := unix.Mount("tmpfs", target, "tmpfs", scratchFlags, options); err != nil {
		return fmt.Errorf("mounting the scratch directory: %w", err)
	}
	if err := copyTree(from, target); err != nil {
		return fmt.Errorf("copying the files the interpreter starts with: %w", err)
	}
	return nil
}

// holds is what the files and the directories of dir take in a tmpfs. dir is
// what the runner wrote for the interpreter (writeScratch), however deep the
// directories of its bundle go.
func holds(dir string) (usage, error) {
	var held usage
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == dir {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		held.count(info)
		return nil
	})
	return held, err
}

// copyTree copies the files and the directories of from into the directory
// to, with their modes. from is what the runner wrote for the interpreter,
// which is files and directories and nothing else.
func copyTree(from, to string) error {
	return filepath.WalkDir(from, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == from {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		target := filepath.Join(to, rel)
		switch {
		case info.IsDir():
			return os.Mkdir(target, info.Mode().Perm())
		case info.Mode().IsRegular():
			return copyFile(path, target, info.Mode().Perm())
		}
		return fmt.Errorf("%s is neither a file nor a directory", rel)
	})
}

// copyFile copies the file at from to a new file at to, with the mode perm.
func copyFile(from, to string, perm fs.FileMode) (err error) {
	//nolint:gosec // G304: from is a file the runner wrote for the interpreter.
	src, err := os.Open(from)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()
	//nolint:gosec // G304: to is under the root this process builds, named after the file it copies.
	dst, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, dst.Close()) }()
	_, err = io.Copy(dst, src)
	return err
}

// mapIDs makes sandboxID, in the user namespace of this process, the user and
// the group to are outside it. A process may map its own user and group so,
// and only once; it gives up setting its groups in exchange.
func mapIDs(to outerIDs) error {
	for _, m := range []struct{ file, line string }{
		{"/proc/self/setgroups", "deny"},
		{"/proc/self/gid_map", fmt.Sprintf("%d %d 1\n", sandboxID, to.GID)},
		{"/proc/self/uid_map", fmt.Sprintf("%d %d 1\n", sandboxID, to.UID)},
	} {
		if err := os.WriteFile(m.file, []byte(m.line), 0); err != nil {
			return fmt.Errorf("mapping the user of the sandbox: %w", err)
		}
	}
	return nil
}

// showReadOnly makes path of the host visible, read-only, at the same path
// under root. A path the host does not have is left out; a symbolic link is
// copied, so that it points where it points on the host.
func showReadOnly(root, path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	target := filepath.Join(root, path)
	if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
		return err
	}
	switch {
	case info.Mode()&os.ModeSymlink != 0:
		link, err := os.Readlink(path)
		if err != nil {
			return err
		}
		return os.Symlink(link, target)
	case info.IsDir():
		err = os.Mkdir(target, 0o750)
	default:
		err = touch(target)
	}
	if err != nil {
		return err
	}
	return bind(path, target, unix.MS_RDONLY|unix.MS_NOSUID|unix.MS_NODEV)
}

// showDevices gives the interpreter the devices a program takes for granted:
// /dev/null, /dev/zero, /dev/full, /dev/random and /dev/urandom.
func showDevices(root string) error {
	dev := filepath.Join(root, "dev")
	if err := os.Mkdir(dev, 0o750); err != nil {
		return err
	}
	for _, name := range []string{"null", "zero", "full", "random", "urandom"} {
		target := filepath.Join(dev, name)
		if err := touch(target); err != nil {
			return err
		}
		if err := bind(filepath.Join("/dev", name), target, unix.MS_NOSUID|unix.MS_NOEXEC); err != nil {
			return fmt.Errorf("showing /dev/%s: %w", name, err)
		}
	}
	return nil
}

// showProc gives the interpreter a /proc of its own process namespace, in
// which it sees itself and nothing else.
//
// The kernel refuses a /proc of their own to the processes of a container
// whose /proc hides some of its files, as container runtimes do by default.
// There the interpreter gets a /proc with only /proc/self/statm in it, its
// own, which its memory limit is computed from (see limitsSource).
func showProc(root string) error {
	proc := filepath.Join(root, "proc")
	if err := os.Mkdir(proc, 0o750); err != nil {
		return err
	}
	if unix.Mount("proc", proc, "proc", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, "") == nil {
		return nil
	}
	self := filepath.Join(proc, "self")
	if err := os.Mkdir(self, 0o750); err != nil {
		return err
	}
	statm := filepath.Join(self, "statm")
	if err := touch(statm); err != nil {
		return err
	}
	// /proc/self is this process here, which the interpreter becomes.
	if err := bind("/proc/self/statm", statm, unix.MS_RDONLY|unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC); err != nil {
		return fmt.Errorf("showing /proc/self/statm: %w", err)
	}
	return nil
}

// enterRoot makes root the root of this mount namespace, lets go of the
// host's, which nothing here sees again, makes the root read-only, and moves
// into the scratch directory.
func enterRoot(root string) error {
	if err := unix.Chdir(root); err != nil {
		return err
	}
	if err := unix.PivotRoot(".", "."); err != nil {
		return fmt.Errorf("changing the root: %w", err)
	}
	if err := unix.Unmount(".", unix.MNT_DETACH); err != nil {
		return fmt.Errorf("letting go of the host's root: %w", err)
	}
	if err := unix.Mount("", "/", "", unix.MS_REMOUNT|unix.MS_BIND|unix.MS_RDONLY|unix.MS_NOSUID|unix.MS_NODEV, ""); err != nil {
		return fmt.Errorf("making the root read-only: %w", err)
	}
	return unix.Chdir(sandboxWork)
}

// bind mounts source on target, then sets flags on that mount. The flags the
// mount had where it came from, which a user namespace may not lift, are
// kept.
func bind(source, target string, flags uintptr) error {
	if err := unix.Mount(source, target, "", unix.MS_BIND, ""); err != nil {
		return err
	}
	var st unix.Statfs_t
	if err := unix.Statfs(target, &st); err != nil {
		return err
	}
	return unix.Mount("", target, "", unix.MS_BIND|unix.MS_REMOUNT|flags|kept(st.Flags), "")
}

// kept are the flags of a mount, as statfs reports them, that a remount must
// repeat. Their width depends on the architecture.
func kept[F int32 | int64](statfs F) uintptr {
	flags := uintptr(0)
	for st, ms := range map[F]uintptr{
		unix.ST_RDONLY: unix.MS_RDONLY, unix.ST_NOSUID: unix.MS_NOSUID, unix.ST_NODEV: unix.MS_NODEV,
		unix.ST_NOEXEC: unix.MS_NOEXEC, unix.ST_NOATIME: unix.MS_NOATIME, unix.ST_NODIRATIME: unix.MS_NODIRATIME,
		unix.ST_RELATIME: unix.MS_RELATIME,
	} {
		if statfs&st != 0 {
			flags |= ms
		}
	}
	if flags&(unix.MS_NOATIME|unix.MS_RELATIME) == 0 {
		flags |= unix.MS_STRICTATIME
	}
	return flags
}

// becomeInterpreter starts the interpreter in place of this program: argv[0]
// is its path. It holds no capability and can gain none, whatever it runs.
func becomeInterpreter(argv, env []string) error {
	if len(argv) == 0 {
		return errors.New("no interpreter to start")
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("refusing new privileges: %w", err)
	}
	if err := unix.Prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0); err != nil {
		return fmt.Errorf("dropping the capabilities: %w", err)
	}
	//nolint:gosec // G204: argv is the interpreter command the runner built.
	return fmt.Errorf("starting the interpreter: %w", syscall.Exec(argv[0], argv, env))
}

// touch creates an empty file at path, for a file to be mounted on.
func touch(path string) error {
	//nolint:gosec // G304: path is under the root this process builds, named after a path of the host it shows there.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	return f.Close()
}
