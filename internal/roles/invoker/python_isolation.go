package invoker

import (
	"context"
	"errors"
	"os"
	"os/exec"
	goruntime "runtime"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// pythonProbeTimeout bounds the try of the isolation of cs-python at start.
// An interpreter that runs nothing starts in well under a second.
const pythonProbeTimeout = 10 * time.Second

// pythonProbe is the cs-python runtime as the invoker tries it at start
// (python.Runner.Probe): it starts one interpreter that runs nothing, as it
// starts those of functions, and says why it could not. An error that wraps
// exec.ErrNotFound means there is no python3.
type pythonProbe interface {
	Probe(ctx context.Context) error
}

// probeOf returns the cs-python runtime of runtimes, when it can be tried.
func probeOf(runtimes *runtime.Registry) pythonProbe {
	h, _ := runtimes.Lookup(domain.RuntimeCSPython)
	probe, _ := h.(pythonProbe)
	return probe
}

// pythonPlatform is what the isolation of cs-python depends on besides the
// configuration: the system, which has the namespaces when it is Linux, and
// whether the server runs as root.
type pythonPlatform struct {
	linux bool
	root  bool
}

// currentPlatform is the platform of this process.
func currentPlatform() pythonPlatform {
	return pythonPlatform{linux: goruntime.GOOS == "linux", root: os.Geteuid() == 0}
}

// logLevel is the level of what the invoker logs at start.
type logLevel int

const (
	logNone logLevel = iota
	logInfo
	logWarn
	logError
)

// pythonIsolation is what the invoker found, at start, of the isolation of
// its cs-python interpreters.
type pythonIsolation struct {
	// isolated: an interpreter ran in namespaces of its own.
	isolated bool
	// level and message are what the invoker logs; logNone logs nothing.
	level   logLevel
	message string
	// readiness is the line /readyz adds about cs-python.
	readiness string
}

// isolatesPython says whether the invoker runs each cs-python interpreter in
// namespaces of its own, as cs_invoker_pool.isolation.python says. A Config
// built in code that says nothing runs them as the user of the invoker; Load
// gives a configuration file that says nothing the namespaces.
func isolatesPython(pool config.InvokerPool) bool {
	return pool.Isolation.Python == config.PythonIsolationNamespaces
}

// checkPython finds out how the cs-python interpreters of an invoker run:
// with mode (cs_invoker_pool.isolation.python) namespaces on Linux it tries
// probe once, and otherwise it goes by what the platform and the
// configuration say. probe is nil when the invoker runs no cs-python.
func checkPython(ctx context.Context, mode string, platform pythonPlatform, probe pythonProbe) pythonIsolation {
	switch {
	case mode == config.PythonIsolationNone:
		return unisolated("cs_invoker_pool.isolation.python is none", "cs_invoker_pool.isolation.python: none", platform.root,
			"cs-python functions run as the user of the server, and read what it reads, the processes of other functions among it; "+
				"for installations that run only code they trust", logWarn)
	case mode != config.PythonIsolationNamespaces:
		return unisolated("cs-python interpreters are not isolated", "", platform.root, "", logNone)
	case !platform.linux:
		return unisolated("only Linux has the namespaces of cs_invoker_pool.isolation.python", "only Linux has the namespaces", platform.root,
			"cs-python functions run as the user of the server", logInfo)
	case probe == nil:
		return pythonIsolation{readiness: "cs-python: not run by this invoker"}
	}
	ctx, cancel := context.WithTimeout(ctx, pythonProbeTimeout)
	defer cancel()
	err := probe.Probe(ctx)
	switch {
	case err == nil:
		return pythonIsolation{
			isolated: true, level: logInfo,
			message:   "cs-python: each interpreter runs in Linux namespaces of its own (cs_invoker_pool.isolation.python: namespaces)",
			readiness: "cs-python: isolated in Linux namespaces",
		}
	case errors.Is(err, exec.ErrNotFound):
		return pythonIsolation{
			level:     logInfo,
			message:   "cs-python: " + err.Error() + ": cs-python functions fail with RuntimeUnavailable on this invoker, and the isolation of their interpreters was not tried",
			readiness: "cs-python: unavailable, python3 is not on PATH",
		}
	}
	return pythonIsolation{
		level: logError,
		message: "cs-python: the interpreters cannot be isolated on this invoker, and every cs-python function fails with IsolationUnavailable " +
			"until they can; cs-js and cs-wasm functions are not affected. Why: " + err.Error() + ". " + isolationRemedy,
		readiness: "cs-python: isolation unavailable, cs-python functions fail with IsolationUnavailable: " + err.Error(),
	}
}

// isolationRemedy is what an operator does when the namespaces of cs-python
// are refused.
const isolationRemedy = "Let the server create user, mount, PID, network, IPC and UTS namespaces and mount in them: " +
	"under AppArmor, as on Kubernetes nodes, run the invoker's container with the profile Unconfined, or a profile of your own " +
	"that allows them (the Helm chart's appArmorProfile.invokerPool); on hosts that let only the programs AppArmor names create " +
	"user namespaces, as Ubuntu 24.04 does, set the sysctl kernel.apparmor_restrict_unprivileged_userns=0; a seccomp profile " +
	"must allow unshare, clone and mount. For installations that run only code they trust, cs_invoker_pool.isolation.python: none " +
	"runs the interpreters as the user of the server instead. See the wiki page Operators-Deployment-Kubernetes"

// unisolated is what an invoker whose interpreters run as the user of the
// server says, for why (said, when not empty, at level). As root that is a
// warning whatever why is: every interpreter runs as root, which the files
// of the other interpreters are open to, and their memory with
// CAP_SYS_PTRACE.
func unisolated(why, short string, root bool, said string, level logLevel) pythonIsolation {
	p := pythonIsolation{readiness: "cs-python: not isolated"}
	if short != "" {
		p.readiness += " (" + short + ")"
	}
	if said != "" {
		p.level, p.message = level, why+": "+said
	}
	if root {
		p.readiness += ", and the interpreters run as root"
		p.level, p.message = logWarn, why+", and the server runs as root: so does every cs-python interpreter. It reads every file "+
			"in its view whatever its mode, those of the server and of the other interpreters among them, whatever their tenant, and, "+
			"where root holds CAP_SYS_PTRACE, their memory too, since being not dumpable does not keep root out. Run the server as "+
			"a user other than root, or isolate the interpreters (cs_invoker_pool.isolation.python: namespaces, on Linux)"
	}
	return p
}

// startPython finds out how the cs-python interpreters of the invoker run,
// logs it once, and keeps it for the readiness and the metrics.
func (e *Executor) startPython(ctx context.Context) {
	found := checkPython(ctx, e.cfg.CSInvokerPool.Isolation.Python, e.platform, e.pythonProbe)
	e.python.Store(&found)
	switch found.level {
	case logInfo:
		e.logger.Info(ctx, found.message)
	case logWarn:
		e.logger.Warn(ctx, found.message)
	case logError:
		e.logger.Error(ctx, found.message)
	case logNone:
	}
}

// pythonReadiness is the line of the readiness about cs-python.
func (e *Executor) pythonReadiness() string {
	if found := e.python.Load(); found != nil {
		return found.readiness
	}
	return "cs-python: not tried yet"
}

// pythonIsolated is 1 when the cs-python interpreters of the invoker run in
// namespaces of their own, as found at start, and 0 otherwise.
func (e *Executor) pythonIsolated() float64 {
	if found := e.python.Load(); found != nil && found.isolated {
		return 1
	}
	return 0
}
