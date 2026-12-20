//go:build unix

package worker

import "github.com/osvaldoandrade/sous/internal/runtime"

// runner returns the cs-js runner of an invocation, wired with the registry
// of the process's other runtimes: what functions keep and publish goes to
// the invoker.
func (c *child) runner(run runMessage) *runtime.Runner {
	wiring := runtime.Wiring{
		KV:                remoteKV{c},
		CodeQ:             remoteCodeQ{c},
		MaxResultBytes:    run.MaxResultBytes,
		MaxErrorBytes:     run.MaxErrorBytes,
		MaxLogBytes:       run.MaxLogBytes,
		AllowPrivateHosts: run.AllowPrivateHosts,
	}
	return runtime.New(wiring, c.assemble.Build(wiring))
}
