// Package roles holds what the roles of the Sous server share. A role is one
// of the jobs the server does (control plane, HTTP gateway, invoker, Cadence
// poller); a process runs the roles it is started with, and the packages
// below this one implement them.
package roles

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// The names of the roles, as the --roles flag takes them.
const (
	Control = "control"
	Gateway = "gateway"
	Invoker = "invoker"
	Cadence = "cadence"
)

// Deps is what the roles of one process share.
type Deps struct {
	Config  config.Config
	Store   persistence.Provider
	Broker  messaging.Provider
	Secrets secrets.Provider
	AuthN   authz.Provider
	// Invoker runs functions for the roles that have a caller waiting. It is
	// the invoker role of this process, or a client of one elsewhere.
	Invoker invoke.Invoker
	// Metrics are served at /metrics by every role, or by ServeMetrics when
	// they have a listener of their own (server.metrics.addr). Nil measures
	// nothing.
	Metrics *observability.Metrics
	// Tracing traces the requests and invocations of the roles and carries
	// their trace context between the processes of the installation
	// (server.tracing). Nil traces nothing.
	Tracing *observability.Tracing
	// Installation is the identity the processes of this installation show
	// and recognize each other by. The invoker role needs it.
	Installation *invoke.Installation
	// Runtimes builds the runtimes the invoker role runs functions on in its
	// own process, with what it gives every function. Nil runs cs-js alone.
	Runtimes runtime.Assembler
	// Cadence is the Cadence frontend, built from cs_cadence_poller.cadence;
	// nil when the configuration names none. The cadence role needs it.
	Cadence cadence.Frontend
	// CadenceHeartbeats records the heartbeats of the activities the
	// invoker role runs (cs.cadence.heartbeat), at the rate
	// cs_cadence_poller.heartbeat.max_per_second allows. Nil when there is
	// no Cadence: a heartbeat then fails.
	CadenceHeartbeats runtime.CadenceProvider
	// CadenceDomains are the Cadence domains of each tenant, which the
	// composition root takes from cs_cadence_poller.tenant_domains: the
	// domains its worker bindings may name, its workflows may reach, and
	// its functions may list in their manifests and call. Nil gives no
	// tenant a domain.
	CadenceDomains domain.CadenceDomains
	// CadenceWorkflows is the workflow API of the Cadence frontend, built
	// from cs_cadence_poller.cadence, which the invoker role serves the
	// calls of functions to Cadence from (cs.cadence.startWorkflow and the
	// calls beside it), on the domains of each tenant. Nil when there is no
	// Cadence: such a call then fails with CS_CADENCE_UNAVAILABLE.
	CadenceWorkflows cadence.Workflows
	// Reading is how the roles read what an invocation names: the caches
	// that the roles of the process share, and the budget of each read
	// (server.invocation_reads). A change made through Store makes the
	// caches forget what it touches. The zero value keeps nothing and gives
	// each read the time of its caller.
	Reading invocation.Reading
	// EgressPolicies keeps the egress policy of each tenant, as the invoker
	// applies it. Nil keeps none.
	EgressPolicies invocation.Cache[string, *egress.Policy]
	// Recorder makes the activations of the invoker role durable. The
	// composition root builds it, and drains it when the process ends. Nil
	// writes each activation before its invocation is answered.
	Recorder invocation.Recorder
}

// Serve runs an HTTP server until ctx ends, then lets requests in flight
// finish for up to grace (server.shutdown_grace_ms) before it closes them. It
// returns nil when it stopped because ctx ended.
func Serve(ctx context.Context, server *http.Server, grace time.Duration) error {
	failed := make(chan error, 1)
	go func() { failed <- server.ListenAndServe() }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), grace)
	defer cancel()
	if err := server.Shutdown(stop); err != nil {
		_ = server.Close()
	}
	if err := <-failed; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// ServeMetrics serves the metrics of the process, and nothing else, on the
// listener server.metrics.addr names, until ctx ends. The routers of the
// roles leave /metrics out when it names one.
func ServeMetrics(ctx context.Context, deps Deps) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", deps.Metrics.Handler())
	return Serve(ctx, &http.Server{
		Addr:              deps.Config.MetricsAddr(),
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}, deps.Config.ShutdownGrace())
}

// Ready reports whether the storage and the queue answer.
func Ready(ctx context.Context, deps Deps) error {
	if err := deps.Store.Ping(ctx); err != nil {
		return err
	}
	return deps.Broker.Ping(ctx)
}
