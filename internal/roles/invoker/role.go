package invoker

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/roles"
)

// serverIdleTimeout is how long the invoker's server keeps a connection that
// has nothing to do. The clients that reach it close theirs sooner (see
// tikti.IdleConnTimeout), so that no invocation goes out on a connection the
// server is closing.
const serverIdleTimeout = 60 * time.Second

// Run serves the invoker role until ctx ends: the endpoint where the other
// processes of the installation send the invocations their callers wait
// for, and the consumers of the work that nobody waits for.
func (e *Executor) Run(ctx context.Context) error {
	defer e.Close()
	e.startPython(ctx)
	mux := http.NewServeMux()
	mux.Handle("/metrics", e.metrics.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	// The readiness depends on the storage and the queue alone: an invoker
	// whose cs-python interpreters cannot be isolated still runs cs-js and
	// cs-wasm functions. Its last line says how cs-python runs.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		err := e.store.Ping(r.Context())
		if err == nil {
			err = e.broker.Ping(r.Context())
		}
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(err.Error() + "\n" + e.pythonReadiness() + "\n"))
			return
		}
		_, _ = w.Write([]byte("ready\n" + e.pythonReadiness() + "\n"))
	})
	mux.Handle(invoke.Path, e.tracing.Middleware("invoker")(invoke.Handler(e, e.installation.Verify)))
	server := &http.Server{
		Addr:              e.cfg.CSInvokerPool.HTTP.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       serverIdleTimeout,
	}

	var consumers sync.WaitGroup
	for range max(1, e.cfg.CSInvokerPool.Workers.Threads) {
		consumers.Add(1)
		go func() {
			defer consumers.Done()
			for ctx.Err() == nil {
				if err := e.broker.ConsumeInvocations(ctx, e.handleQueued); err != nil && ctx.Err() == nil {
					e.logger.Error(ctx, "consumer failed: "+err.Error())
					time.Sleep(500 * time.Millisecond)
				}
			}
		}()
	}
	// Ticks are few and short to hand out, next to invocations.
	for range min(4, max(1, e.cfg.CSInvokerPool.Workers.Threads)) {
		consumers.Add(1)
		go func() {
			defer consumers.Done()
			for ctx.Err() == nil {
				if err := e.broker.ConsumeSchedules(ctx, e.handleScheduleTick); err != nil && ctx.Err() == nil {
					e.logger.Error(ctx, "schedule consumer failed: "+err.Error())
					time.Sleep(500 * time.Millisecond)
				}
			}
		}()
	}
	consumers.Add(1)
	go func() {
		defer consumers.Done()
		e.runSubscriptions(ctx)
	}()
	err := roles.Serve(ctx, server, e.cfg.ShutdownGrace())
	consumers.Wait()
	return err
}
