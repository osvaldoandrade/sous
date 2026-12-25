//go:build unix

package worker

import (
	"cmp"

	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// runtimeSettings are what the runtimes of a process are built for. A Pool
// sends them with every invocation, and the same ones to every process.
type runtimeSettings struct {
	maxResultBytes    int
	maxErrorBytes     int
	maxLogBytes       int
	codeCacheBytes    int64
	allowPrivateHosts bool
	isolatePython     bool
	pythonScratchMB   int
}

func settingsOf(run runMessage) runtimeSettings {
	return runtimeSettings{
		maxResultBytes:    run.MaxResultBytes,
		maxErrorBytes:     run.MaxErrorBytes,
		maxLogBytes:       run.MaxLogBytes,
		codeCacheBytes:    run.CodeCacheBytes,
		allowPrivateHosts: run.AllowPrivateHosts,
		isolatePython:     run.IsolatePython,
		pythonScratchMB:   run.PythonScratchMB,
	}
}

// builtRuntimes are the runtimes of a process and the settings they were
// built for.
type builtRuntimes struct {
	settings runtimeSettings
	// runner runs cs-js, and hands a function of another runtime to the
	// registry the process assembled.
	runner *runtime.Runner
}

// runner returns the cs-js runner of the process, wired with the registry of
// its other runtimes. The first invocation builds them, over one HTTP
// transport through which all of them send the requests of functions, one
// cache in which all of them keep the code they compiled and one memo of
// what they read from the bundle; every later invocation runs on what it
// built, on the code it compiled and on the bundle it read, since a Pool
// sends the same settings each time. Settings that differ, which no Pool
// sends, would build them anew. Invocations come one at a time, so nothing
// else touches them.
func (c *child) runner(run runMessage) *runtime.Runner {
	settings := settingsOf(run)
	if c.runtimes == nil || c.runtimes.settings != settings {
		c.runtimes = &builtRuntimes{settings: settings, runner: c.buildRuntimes(settings)}
	}
	return c.runtimes.runner
}

// buildRuntimes wires the runtimes of the process: what functions keep and
// publish goes to the invoker, their requests leave through one client, their
// compiled code stays in one cache, and what was read from their bundle in
// one memo.
func (c *child) buildRuntimes(settings runtimeSettings) *runtime.Runner {
	guard := !settings.allowPrivateHosts
	wiring := runtime.Wiring{
		KV:                remoteKV{c},
		CodeQ:             remoteCodeQ{c},
		Cadence:           remoteCadence{c},
		Workflows:         remoteWorkflows{c},
		Invoker:           remoteInvoker{c},
		MaxResultBytes:    settings.maxResultBytes,
		MaxErrorBytes:     settings.maxErrorBytes,
		MaxLogBytes:       settings.maxLogBytes,
		HTTPClient:        egress.NewHTTPClient(func() bool { return guard }),
		AllowPrivateHosts: settings.allowPrivateHosts,
		IsolatePython:     settings.isolatePython,
		PythonScratchMB:   settings.pythonScratchMB,
		// The process runs one version of one function, one invocation at a
		// time: the interpreter of a cs-python function serves the next.
		KeepPython: true,
		Code:       runtime.NewCodeCache(cmp.Or(settings.codeCacheBytes, runtime.DefaultCodeCacheBytes)),
		// The process is sent its bundle once and gives the same bytes to
		// every invocation (listen): what the first one reads from them, the
		// next ones find.
		Bundles: runtime.NewOpenBundles(runtime.DefaultOpenBundles, runtime.DefaultOpenBundleBytes),
	}
	return runtime.New(wiring, c.assemble.Build(wiring))
}
