// Package poller is the Cadence role of the server. It keeps one set of
// long polls per enabled worker binding whose tenant owns its domain, runs
// the function of each activity it is handed on the invoker, runs the
// workflow function of each decision task in process, and answers Cadence
// with the outcomes.
package poller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/roles"
)

type poller struct {
	cfg    config.Config
	store  persistence.Provider
	broker messaging.Provider
	// invoker runs the function of an activity while Cadence waits for it.
	invoker invoke.Invoker
	metrics *observability.Metrics
	// client is the Cadence frontend the poller takes tasks from and
	// answers them to.
	client cadence.Frontend
	// domains are the Cadence domains of each tenant: a binding whose tenant
	// does not own its domain is not polled.
	domains domain.CadenceDomains
	logger  *observability.Logger
	now     func() time.Time

	// mu guards running, the bindings whose poll loops run, by bindingKey,
	// and unowned.
	mu      sync.Mutex
	running map[string]*runningBinding
	// unowned are the enabled bindings left out because their tenant does
	// not own their domain, by bindingKey, with that domain.
	unowned map[string]string

	// activities are the activities accepted and not yet answered.
	activities *inflight
	// work counts the goroutines of the role: the refresh loop, the poll
	// loops and the activities in flight.
	work sync.WaitGroup
}

// Run serves the Cadence poller role until ctx ends. It then gives the
// activities in flight up to the shutdown grace (server.shutdown_grace_ms)
// to be answered to Cadence before it returns. It reaches Cadence through
// deps.Cadence, which the composition root builds from
// cs_cadence_poller.cadence.
func Run(ctx context.Context, deps roles.Deps) error {
	if deps.Cadence == nil {
		return errors.New("the cadence role needs the Cadence frontend: set cs_cadence_poller.cadence.addr")
	}
	return newPoller(deps, observability.NewLogger("cs-cadence-poller")).run(ctx)
}

// run serves the role until ctx ends or its HTTP server fails, then waits
// for the goroutines it started, for up to the shutdown grace.
func (p *poller) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	p.work.Go(func() { p.refreshLoop(ctx) })
	served := make(chan error, 1)
	go func() {
		// A server that cannot serve stops the role.
		served <- p.serveHTTP(ctx)
		cancel()
	}()
	<-ctx.Done()
	if !p.drain(p.cfg.ShutdownGrace()) {
		p.logger.Warn(ctx, fmt.Sprintf("the shutdown grace ended with %d activities in flight", p.activities.count()))
	}
	return <-served
}

// drain waits for the goroutines of the role to return, for up to grace. It
// reports whether they did.
func (p *poller) drain(grace time.Duration) bool {
	done := make(chan struct{})
	go func() {
		p.work.Wait()
		close(done)
	}()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// newPoller builds the poller of the bindings in deps.Store, which talks to
// Cadence through deps.Cadence and polls only the domains deps.CadenceDomains
// gives the tenants.
func newPoller(deps roles.Deps, logger *observability.Logger) *poller {
	return &poller{
		cfg:        deps.Config,
		store:      deps.Store,
		broker:     deps.Broker,
		invoker:    deps.Invoker,
		metrics:    deps.Metrics,
		client:     deps.Cadence,
		domains:    deps.CadenceDomains,
		logger:     logger,
		now:        time.Now,
		running:    make(map[string]*runningBinding),
		unowned:    make(map[string]string),
		activities: newInflight(),
	}
}

// serveHTTP serves the probes and the metrics of the role, where the
// configuration says (cs_cadence_poller.http.addr), until ctx ends.
func (p *poller) serveHTTP(ctx context.Context) error {
	mux := http.NewServeMux()
	if p.cfg.MetricsAddr() == "" {
		mux.Handle("/metrics", p.metrics.Handler())
	}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		err := p.store.Ping(r.Context())
		if err == nil {
			err = p.broker.Ping(r.Context())
		}
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(err.Error()))
			return
		}
		_, _ = w.Write([]byte("ready"))
	})
	server := &http.Server{Addr: p.cfg.CSCadencePoller.HTTP.Addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	return roles.Serve(ctx, server, p.cfg.ShutdownGrace())
}
