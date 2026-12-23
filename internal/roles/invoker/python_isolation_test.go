package invoker

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	goruntime "runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// syncBuffer is a log the role writes while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// pythonRole is an invoker built as cs-server builds it, whose cs-python
// interpreters are isolated as python says (cs_invoker_pool.isolation.python)
// on the runtimes runtimes builds.
func pythonRole(t *testing.T, python string, runtimes runtime.Assembler) *Executor {
	t.Helper()
	cfg := config.Config{}
	cfg.CSInvokerPool.Isolation.Python = python
	cfg.CSInvokerPool.Workers.Threads = 1
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	installation, err := invoke.NewInstallation(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	e, err := New(roles.Deps{
		Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil),
		Installation: installation, Metrics: observability.NewMetrics(), Runtimes: runtimes,
	})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// serve runs the role until the test ends, and returns how to GET a path of
// its listener.
func serve(t *testing.T, e *Executor) (get func(path string) (int, string)) {
	t.Helper()
	listener := httptest.NewServer(nil)
	addr := listener.Listener.Addr().String()
	listener.Close()
	e.cfg.CSInvokerPool.HTTP.Addr = addr
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("the role did not stop")
		}
	})
	return func(path string) (int, string) {
		t.Helper()
		var lastErr error
		for range 200 {
			resp, err := http.Get("http://" + addr + path)
			if err != nil {
				lastErr = err
				time.Sleep(10 * time.Millisecond)
				continue
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			return resp.StatusCode, string(raw)
		}
		t.Fatalf("GET %s: %v", path, lastErr)
		return 0, ""
	}
}

// An invoker whose cs-python interpreters run as the user of the server says
// so in its readiness, and stays ready: its cs-js and cs-wasm functions run.
// Its metrics say that cs-python is not isolated.
func TestTheReadinessOfTheInvokerSaysWhetherPythonIsIsolated(t *testing.T) {
	e := pythonRole(t, config.PythonIsolationNone, testRuntimes)
	e.logger = observability.NewLoggerWithWriter("test", io.Discard)
	get := serve(t, e)
	status, body := get("/readyz")
	if status != http.StatusOK || !strings.HasPrefix(body, "ready\n") || !strings.Contains(body, "cs-python: not isolated") {
		t.Fatalf("/readyz = %d %q, want 200 that says cs-python is not isolated", status, body)
	}
	if _, metrics := get("/metrics"); !hasLine(metrics, "cs_python_isolation_available 0") {
		t.Fatalf("the metrics do not say that cs-python is not isolated:\n%s", metrics)
	}
}

// At start, an invoker that isolates cs-python tries it once, with the real
// runtime: on Linux it runs an interpreter in its namespaces, or says why it
// could not; elsewhere it says that only Linux has them. Either way the
// invoker is ready.
func TestTheInvokerTriesThePythonIsolationAtStart(t *testing.T) {
	e := pythonRole(t, config.PythonIsolationNamespaces, testRuntimes)
	log := &syncBuffer{}
	e.logger = observability.NewLoggerWithWriter("test", log)
	get := serve(t, e)
	status, body := get("/readyz")
	if status != http.StatusOK {
		t.Fatalf("/readyz = %d %q", status, body)
	}
	_, metrics := get("/metrics")
	switch {
	case goruntime.GOOS != "linux":
		if !strings.Contains(body, "cs-python: not isolated") || !strings.Contains(body, "only Linux") || !hasLine(metrics, "cs_python_isolation_available 0") {
			t.Fatalf("/readyz = %q", body)
		}
	case strings.Contains(body, "cs-python: isolated"):
		if !hasLine(metrics, "cs_python_isolation_available 1") {
			t.Fatalf("an invoker that isolates cs-python says otherwise in its metrics:\n%s", metrics)
		}
	case os.Getenv("SOUS_REQUIRE_PYTHON_ISOLATION") != "":
		t.Fatalf("SOUS_REQUIRE_PYTHON_ISOLATION is set and the invoker says %q; its log:\n%s", body, log)
	case !strings.Contains(body, "cs-python: isolation unavailable") && !strings.Contains(body, "python3 is not on PATH"):
		t.Fatalf("/readyz = %q, want the reason cs-python is not isolated", body)
	}
	t.Logf("/readyz:\n%s\nlog:\n%s", body, log)
}

// probeDouble stands for the cs-python runtime as the invoker probes it.
type probeDouble struct {
	err   error
	calls int
}

func (p *probeDouble) Name() string { return domain.RuntimeCSPython }

func (p *probeDouble) Probe(context.Context) error {
	p.calls++
	return p.err
}

// What the invoker makes of the isolation of cs-python at start: whether it
// tries it, what it logs and at which level, what its readiness says, and
// whether its metrics count cs-python as isolated.
func TestWhatTheInvokerSaysOfThePythonIsolation(t *testing.T) {
	refused := fmt.Errorf("cs-python cannot run the interpreter in namespaces of its own on this invoker: making the mounts private: %w", syscall.EACCES)
	noPython := fmt.Errorf("python3 is not on PATH: %w", exec.ErrNotFound)
	linux, linuxRoot, other, otherRoot := pythonPlatform{linux: true}, pythonPlatform{linux: true, root: true}, pythonPlatform{}, pythonPlatform{root: true}
	for name, tc := range map[string]struct {
		mode     string
		platform pythonPlatform
		probe    *probeDouble
		isolated bool
		level    logLevel
		// says are in the log, ready in the readiness.
		says, ready []string
	}{
		"isolated": {
			mode: config.PythonIsolationNamespaces, platform: linux, probe: &probeDouble{}, isolated: true,
			level: logInfo, says: []string{"namespaces of its own"}, ready: []string{"cs-python: isolated"},
		},
		"isolated as root": {
			mode: config.PythonIsolationNamespaces, platform: linuxRoot, probe: &probeDouble{}, isolated: true,
			level: logInfo, says: []string{"namespaces of its own"}, ready: []string{"cs-python: isolated"},
		},
		"namespaces refused": {
			mode: config.PythonIsolationNamespaces, platform: linux, probe: &probeDouble{err: refused},
			level: logError,
			says:  []string{"making the mounts private: permission denied", "IsolationUnavailable", "cs-js and cs-wasm", "AppArmor", "Unconfined", "apparmor_restrict_unprivileged_userns", "isolation.python: none"},
			ready: []string{"cs-python: isolation unavailable", "IsolationUnavailable", "making the mounts private: permission denied"},
		},
		"no python3": {
			mode: config.PythonIsolationNamespaces, platform: linux, probe: &probeDouble{err: noPython},
			level: logInfo, says: []string{"python3 is not on PATH", "RuntimeUnavailable"}, ready: []string{"cs-python: unavailable", "python3 is not on PATH"},
		},
		"no cs-python runtime": {
			mode: config.PythonIsolationNamespaces, platform: linux,
			level: logNone, ready: []string{"cs-python: not run by this invoker"},
		},
		"not Linux": {
			mode: config.PythonIsolationNamespaces, platform: other, probe: &probeDouble{},
			level: logInfo, says: []string{"only Linux"}, ready: []string{"cs-python: not isolated", "only Linux"},
		},
		"not Linux, as root": {
			mode: config.PythonIsolationNamespaces, platform: otherRoot, probe: &probeDouble{},
			level: logWarn, says: []string{"only Linux", "runs as root"}, ready: []string{"cs-python: not isolated", "as root"},
		},
		"none": {
			mode: config.PythonIsolationNone, platform: linux, probe: &probeDouble{},
			level: logWarn, says: []string{"cs_invoker_pool.isolation.python is none", "only code they trust"},
			ready: []string{"cs-python: not isolated", "cs_invoker_pool.isolation.python: none"},
		},
		"none, as root": {
			mode: config.PythonIsolationNone, platform: linuxRoot, probe: &probeDouble{},
			level: logWarn,
			says:  []string{"cs_invoker_pool.isolation.python is none", "runs as root", "of the other interpreters", "their memory", "not dumpable", "a user other than root"},
			ready: []string{"cs-python: not isolated", "cs_invoker_pool.isolation.python: none", "as root"},
		},
		"unset": {
			mode: "", platform: linux, probe: &probeDouble{},
			level: logNone, ready: []string{"cs-python: not isolated"},
		},
		"unset, as root": {
			mode: "", platform: linuxRoot, probe: &probeDouble{},
			level: logWarn, says: []string{"runs as root"}, ready: []string{"cs-python: not isolated", "as root"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var probe pythonProbe
			if tc.probe != nil {
				probe = tc.probe
			}
			got := checkPython(t.Context(), tc.mode, tc.platform, probe)
			if got.isolated != tc.isolated || got.level != tc.level {
				t.Errorf("isolated %v at level %d, want %v at level %d", got.isolated, got.level, tc.isolated, tc.level)
			}
			for _, word := range tc.says {
				if !strings.Contains(got.message, word) {
					t.Errorf("the log %q does not say %q", got.message, word)
				}
			}
			if tc.level == logNone && got.message != "" {
				t.Errorf("the invoker logs %q", got.message)
			}
			for _, word := range tc.ready {
				if !strings.Contains(got.readiness, word) {
					t.Errorf("the readiness %q does not say %q", got.readiness, word)
				}
			}
			if strings.Contains(got.readiness, "\n") || !strings.HasPrefix(got.readiness, "cs-python: ") {
				t.Errorf("the readiness is not one line about cs-python: %q", got.readiness)
			}
			tried := tc.mode == config.PythonIsolationNamespaces && tc.platform.linux
			if tc.probe != nil && (tc.probe.calls == 1) != tried {
				t.Errorf("the isolation was tried %d times", tc.probe.calls)
			}
		})
	}
}

// A refusal of the namespaces leaves the invoker ready, logs one error at
// start and shows in the readiness and the metrics; an isolation that works
// shows as such.
func TestTheInvokerReportsWhatTheProbeFound(t *testing.T) {
	for name, tc := range map[string]struct {
		probe        *probeDouble
		level, ready string
		gauge        string
	}{
		"refused": {probe: &probeDouble{err: fmt.Errorf("making the mounts private: %w", syscall.EACCES)}, level: `"level":"error"`, ready: "cs-python: isolation unavailable", gauge: "cs_python_isolation_available 0"},
		"works":   {probe: &probeDouble{}, level: `"level":"info"`, ready: "cs-python: isolated", gauge: "cs_python_isolation_available 1"},
	} {
		t.Run(name, func(t *testing.T) {
			e := pythonRole(t, config.PythonIsolationNamespaces, func(runtime.Wiring) *runtime.Registry {
				return runtime.NewRegistry(append(runtime.Placeholders(), tc.probe)...)
			})
			e.platform = pythonPlatform{linux: true}
			log := &syncBuffer{}
			e.logger = observability.NewLoggerWithWriter("test", log)
			get := serve(t, e)
			status, body := get("/readyz")
			if status != http.StatusOK || !strings.Contains(body, tc.ready) {
				t.Fatalf("/readyz = %d %q, want 200 with %q", status, body, tc.ready)
			}
			if _, metrics := get("/metrics"); !hasLine(metrics, tc.gauge) {
				t.Fatalf("the metrics have no line %q:\n%s", tc.gauge, metrics)
			}
			lines := 0
			for _, line := range strings.Split(log.String(), "\n") {
				if strings.Contains(line, "cs-python") {
					lines++
				}
			}
			if lines != 1 || !strings.Contains(log.String(), tc.level) || tc.probe.calls != 1 {
				t.Fatalf("the probe ran %d times and the log has %d lines of cs-python, want one at %s:\n%s", tc.probe.calls, lines, tc.level, log)
			}
		})
	}
}
