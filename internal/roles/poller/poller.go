// Package poller is the Cadence role of the server. It keeps one set of
// long polls per enabled worker binding, runs the function of each activity
// it is handed on the invoker, runs the workflow function of each decision
// task in process, and answers Cadence with the outcomes.
package poller

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/idempotency"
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
	client  cadence.Client
	logger  *observability.Logger
	now     func() time.Time

	// mu guards running and bindingSems, the poll loops of each binding and
	// the semaphore that bounds its activities in flight.
	mu          sync.Mutex
	running     map[string]context.CancelFunc
	bindingSems map[string]chan struct{}

	// activities are the activities accepted and not yet answered.
	activities *inflight

	// idemStore deduplicates Cadence activity-task deliveries by hashing the
	// task_token. When a poll returns a task whose token already has a
	// terminal record, we skip publishing a fresh invocation and reply to
	// Cadence with the cached completion instead.
	idemStore idempotency.Store
}

// cadenceIdemTTL is the TTL the poller uses for token-keyed dedup
// reservations. It dominates Cadence's activity heartbeat/retry windows so
// even long-running activities can survive a poller restart without losing
// their dedup state.
const cadenceIdemTTL = 24 * time.Hour

// Run serves the Cadence poller role until ctx ends.
func Run(ctx context.Context, deps roles.Deps) error {
	p := newPoller(deps, cadence.NewHTTPClient(deps.Config.CSCadencePoller.Cadence.Addr), observability.NewLogger("cs-cadence-poller"))
	go p.refreshLoop(ctx)
	go p.consumeHeartbeats(ctx)
	return p.serveHTTP(ctx)
}

// newPoller builds the poller of the bindings in deps.Store, which talks to
// Cadence through client.
func newPoller(deps roles.Deps, client cadence.Client, logger *observability.Logger) *poller {
	return &poller{
		cfg:         deps.Config,
		store:       deps.Store,
		broker:      deps.Broker,
		invoker:     deps.Invoker,
		metrics:     deps.Metrics,
		client:      client,
		logger:      logger,
		now:         time.Now,
		running:     make(map[string]context.CancelFunc),
		bindingSems: make(map[string]chan struct{}),
		activities:  newInflight(),
		idemStore:   idempotency.NewMemoryStore(nil),
	}
}

func (p *poller) serveHTTP(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", p.metrics.Handler())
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
	return roles.Serve(ctx, &http.Server{Addr: ":8084", Handler: mux, ReadHeaderTimeout: 10 * time.Second}, p.cfg.ShutdownGrace())
}
