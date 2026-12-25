package python

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// prober looks, for a few seconds, for what it can reach of the interpreters
// that run next to it, of the files of the server and of the network, and
// says what it found. It names a process it saw by its number, and a file it
// read by what it read. The bridge of another interpreter counts once it
// opens.
const prober = `
import json, os, socket, time
def handler(event, ctx):
    marker = event["marker"].encode()
    me = os.getpid()
    seen = {"others": [], "bridge": [], "cwd": [], "environ": []}
    until = time.time() + 3
    while time.time() < until:
        try:
            pids = [int(p) for p in os.listdir("/proc") if p.isdigit()]
        except OSError:
            pids = []
        for pid in pids:
            if pid == me:
                continue
            if pid not in seen["others"]:
                seen["others"].append(pid)
            for what, path in (("bridge", "/proc/%d/fd/3" % pid), ("bridge", "/proc/%d/fd/4" % pid), ("cwd", "/proc/%d/cwd/function.py" % pid), ("environ", "/proc/%d/environ" % pid)):
                try:
                    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
                    try:
                        data = os.read(fd, 1 << 20) if what != "bridge" else b""
                    finally:
                        os.close(fd)
                except OSError:
                    continue
                if (what != "cwd" or marker in data) and pid not in seen[what]:
                    seen[what].append(pid)
        if seen["bridge"] and seen["cwd"]:
            break
        time.sleep(0.1)
    try:
        with open(event["server_file"]) as f:
            seen["server_file"] = f.read()
    except OSError:
        seen["server_file"] = None
    seen["root"] = sorted(os.listdir("/"))
    seen["work"] = sorted(os.listdir(os.getcwd()))
    seen["interfaces"] = sorted(name for _, name in socket.if_nameindex())
    return {"statusCode": 200, "headers": {}, "body": json.dumps(seen)}
`

// probe is what prober found.
type probe struct {
	Others     []int    `json:"others"`
	Bridge     []int    `json:"bridge"`
	Cwd        []int    `json:"cwd"`
	Environ    []int    `json:"environ"`
	ServerFile *string  `json:"server_file"`
	Root       []string `json:"root"`
	Work       []string `json:"work"`
	Interfaces []string `json:"interfaces"`
}

// An interpreter sees its own scratch directory and its own processes, and
// nothing of the interpreters that run next to it, their bridges among
// them, of the files of the server, or of its network: neither of one that
// runs its function nor of one kept between the invocations of its function.
func TestAnInterpreterIsClosedOffFromTheOthersAndTheServer(t *testing.T) {
	requireIsolation(t)
	manifest := defaultManifest()
	manifest.Limits.TimeoutMS = 30000
	for name, first := range map[string]func(t *testing.T, marker string) (stillThere func() error){
		// The first interpreter waits as it loads its code, which carries
		// the marker, with its bridge open.
		"as it runs its function": func(t *testing.T, marker string) func() error {
			waiting := buildPyBundle(t, manifest, "# "+marker+"\nimport time\ntime.sleep(25)\n")
			ctx, cancel := context.WithCancel(t.Context())
			first := make(chan rt.ExecutionOutput, 1)
			go func() {
				first <- New(rt.Wiring{IsolatePython: true}).Execute(ctx, waiting, defaultInvocation(30*time.Second))
			}()
			t.Cleanup(func() {
				cancel()
				<-first
			})
			waitForInterpreter(t, first)
			return func() error {
				select {
				case early := <-first:
					return fmt.Errorf("the first interpreter ended before the second one looked: %s %+v", early.Status, early.Error)
				default:
					return nil
				}
			}
		},
		// The first interpreter answered, and waits for the next invocation
		// of its function, with its bridge open.
		"kept between invocations": func(t *testing.T, marker string) func() error {
			kept := New(rt.Wiring{IsolatePython: true, KeepPython: true})
			t.Cleanup(kept.Close)
			out := kept.Execute(t.Context(), buildPyBundle(t, manifest, "# "+marker+"\ndef handler(event, ctx):\n    return 1\n"), defaultInvocation(30*time.Second))
			if out.Status != "success" || interpreterOf(os.Getpid()) == 0 {
				t.Fatalf("the first interpreter = %s %+v, kept as %d", out.Status, out.Error, interpreterOf(os.Getpid()))
			}
			return func() error {
				if interpreterOf(os.Getpid()) == 0 {
					return errors.New("the kept interpreter ended before the second one looked")
				}
				return nil
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			// A file that the user of the server can read.
			serverFile := filepath.Join(t.TempDir(), "credentials")
			if err := os.WriteFile(serverFile, []byte("server-only"), 0o600); err != nil {
				t.Fatal(err)
			}
			marker := fmt.Sprintf("marker-%d", time.Now().UnixNano())
			stillThere := first(t, marker)
			req := defaultInvocation(10 * time.Second)
			req.Event = map[string]any{"marker": marker, "server_file": serverFile}
			out := New(rt.Wiring{IsolatePython: true}).Execute(t.Context(), buildPyBundle(t, defaultManifest(), prober), req)
			if out.Status != "success" || out.Result == nil {
				t.Fatalf("the second interpreter = %s %+v, logs %q", out.Status, out.Error, out.Logs)
			}
			var seen probe
			if err := json.Unmarshal([]byte(out.Result.Body), &seen); err != nil {
				t.Fatalf("what the second interpreter found: %v (%s)", err, out.Result.Body)
			}
			if err := stillThere(); err != nil {
				t.Fatal(err)
			}
			checkClosedOff(t, seen)
		})
	}
}

// checkClosedOff fails the test for what an interpreter saw that it should
// not have.
func checkClosedOff(t *testing.T, seen probe) {
	t.Helper()
	if len(seen.Others) > 0 {
		t.Errorf("the interpreter lists processes other than its own: %v", seen.Others)
	}
	if len(seen.Bridge) > 0 {
		t.Errorf("the interpreter opens the bridge of another interpreter through /proc/<pid>/fd: %v", seen.Bridge)
	}
	if len(seen.Cwd) > 0 {
		t.Errorf("the interpreter reads the code of another interpreter through /proc/<pid>/cwd: %v", seen.Cwd)
	}
	if len(seen.Environ) > 0 {
		t.Errorf("the interpreter reads the environment of other processes through /proc/<pid>/environ: %v", seen.Environ)
	}
	if seen.ServerFile != nil {
		t.Errorf("the interpreter reads a file of the server's user outside its scratch directory: %q", *seen.ServerFile)
	}
	if want := []string{entryFile, "manifest.json", auditFile, runtimeFile, moduleFile}; !containsAll(seen.Work, want...) {
		t.Errorf("the scratch directory holds %v, want the bundle %v", seen.Work, want)
	}
	if allowed := sandboxRoot(t); !containsAll(allowed, seen.Root...) {
		t.Errorf("the root of the interpreter holds %v; it holds only what python3 starts from and its own directories, %v", seen.Root, allowed)
	}
	for _, name := range hostInterfaces(t) {
		if slices.Contains(seen.Interfaces, name) {
			t.Errorf("the interpreter has %s, an interface of the host, among %v", name, seen.Interfaces)
		}
	}
}

// sandboxRoot is what the root of an interpreter may hold: the paths of the
// system python3 starts from, and its own /dev, /etc, /proc, /tmp and scratch
// directory.
func sandboxRoot(t *testing.T) []string {
	t.Helper()
	python3, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"dev", "etc", "proc", "tmp", strings.TrimPrefix(sandboxWork, "/")}
	for _, path := range visiblePaths(python3) {
		top, _, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
		names = append(names, top)
	}
	return names
}

// hostInterfaces are the network interfaces of this host that carry an
// address other than a loopback one.
func hostInterfaces(t *testing.T) []string {
	t.Helper()
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, iface := range interfaces {
		addrs, err := iface.Addrs()
		if err != nil || iface.Flags&net.FlagLoopback != 0 || len(addrs) == 0 {
			continue
		}
		names = append(names, iface.Name)
	}
	return names
}

func containsAll(have []string, want ...string) bool {
	for _, w := range want {
		if !slices.Contains(have, w) {
			return false
		}
	}
	return true
}

// waitForInterpreter waits until this process has a python3 child that runs
// the bootstrap of the runner, or until the run that should start it ended.
func waitForInterpreter(t *testing.T, ended <-chan rt.ExecutionOutput) {
	t.Helper()
	until := time.Now().Add(10 * time.Second)
	for time.Now().Before(until) {
		select {
		case out := <-ended:
			t.Fatalf("the first interpreter ended before it was seen: %s %+v %q", out.Status, out.Error, out.Logs)
		default:
		}
		if interpreterOf(os.Getpid()) != 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the first interpreter did not start in 10 s")
}

// interpreterOf returns the process number of a child of parent that runs the
// bootstrap of the runner, or 0 when it has none.
func interpreterOf(parent int) int {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		if state, ppid := processState(pid); ppid != parent || state == "Z" {
			continue
		}
		cmdline, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err == nil && strings.Contains(string(cmdline), auditFile) {
			return pid
		}
	}
	return 0
}

// processState returns the state of the process pid and its parent, or ""
// when there is no such process.
func processState(pid int) (state string, parent int) {
	stat, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return "", 0
	}
	_, rest, _ := strings.Cut(string(stat), ") ")
	fields := strings.Fields(rest)
	if len(fields) < 2 {
		return "", 0
	}
	parent, _ = strconv.Atoi(fields[1])
	return fields[0], parent
}

// The interpreter holds no privilege in its namespaces: it is an ordinary
// user there, and cannot even rename its own host.
func TestAnIsolatedInterpreterHoldsNoPrivilege(t *testing.T) {
	requireIsolation(t)
	src := `
import os, socket
def handler(event, ctx):
    try:
        socket.sethostname("renamed")
        renamed = "renamed"
    except OSError as e:
        renamed = "refused: errno %d" % e.errno
    return {"statusCode": 200, "headers": {}, "body": "%d %d %s %s" % (os.getuid(), os.getgid(), socket.gethostname(), renamed)}
`
	out := New(rt.Wiring{IsolatePython: true}).Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), defaultInvocation(10*time.Second))
	if out.Status != "success" || out.Result == nil {
		t.Fatalf("outcome = %s %+v %q", out.Status, out.Error, out.Logs)
	}
	if want := fmt.Sprintf("%d %d cs-python refused: errno 1", sandboxID, sandboxID); out.Result.Body != want {
		t.Fatalf("the interpreter says %q, want %q", out.Result.Body, want)
	}
}

// An isolated interpreter has no network: whatever socket it opens, even
// without the audit hook that refuses them, reaches nothing, while the same
// interpreter run as the user of the tests reaches this host.
func TestAnIsolatedInterpreterHasNoNetwork(t *testing.T) {
	requireIsolation(t)
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	targets := []string{net.JoinHostPort("127.0.0.1", port)}
	for _, name := range hostInterfaces(t) {
		iface, err := net.InterfaceByName(name)
		if err != nil {
			t.Fatal(err)
		}
		addrs, _ := iface.Addrs()
		for _, a := range addrs {
			if ip, ok := a.(*net.IPNet); ok && ip.IP.To4() != nil {
				targets = append(targets, net.JoinHostPort(ip.IP.String(), port))
			}
		}
	}
	const connects = `
import socket, sys
for target in sys.argv[1:]:
    host, port = target.rsplit(":", 1)
    s = socket.socket()
    s.settimeout(2)
    try:
        s.connect((host, int(port)))
        print(target, "reached")
    except OSError as e:
        print(target, "unreachable", e.errno)
    finally:
        s.close()
`
	for _, isolate := range []bool{false, true} {
		where, err := openPlace(isolate, defaultScratch)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), "python3", append([]string{"-I", "-S", "-c", connects}, targets...)...)
		cmd.Dir, cmd.Env = where.workDir(), childEnv(where.workDir())
		var said strings.Builder
		cmd.Stdout, cmd.Stderr = &said, &said
		err = where.run(cmd, nil)
		where.remove()
		if err != nil {
			t.Fatalf("isolated %v: %v: %s", isolate, err, said.String())
		}
		reached := strings.Count(said.String(), " reached")
		switch {
		case !isolate && reached != len(targets):
			t.Fatalf("the interpreter run as the user of the tests reaches %d of %v:\n%s", reached, targets, said.String())
		case isolate && reached != 0:
			t.Errorf("the isolated interpreter reaches the host:\n%s", said.String())
		}
	}
}

// An isolated interpreter ends with the process that started it, even when
// that process is ended at once, as the invoker ends the process of a
// function that passed a limit; also when it is kept between the invocations
// of its function.
func TestAnIsolatedInterpreterEndsWithTheProcessThatStartedIt(t *testing.T) {
	requireIsolation(t)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, how := range []string{"1", "kept"} {
		t.Run(map[string]string{"1": "as it runs", "kept": "kept"}[how], func(t *testing.T) {
			starter := exec.CommandContext(t.Context(), self, "-test.run=^$")
			starter.Env = append(os.Environ(), envStartsAnInterpreter+"="+how)
			if err := starter.Start(); err != nil {
				t.Fatal(err)
			}
			var interpreter int
			for until := time.Now().Add(10 * time.Second); interpreter == 0 && time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
				interpreter = interpreterOf(starter.Process.Pid)
			}
			if interpreter == 0 {
				_ = starter.Process.Kill()
				_ = starter.Wait()
				t.Fatal("the process did not start its interpreter in 10 s")
			}
			_ = starter.Process.Kill()
			_ = starter.Wait()
			for until := time.Now().Add(5 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
				if state, _ := processState(interpreter); state == "" || state == "Z" {
					return
				}
			}
			t.Fatalf("the interpreter %d outlived the process that started it by 5 s", interpreter)
		})
	}
}
