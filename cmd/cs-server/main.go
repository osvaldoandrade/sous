// cs-server is the Sous server. One binary does every job of the platform,
// and --roles chooses which of them a process does:
//
//	control   the control plane API (functions, versions, schedules, ...)
//	gateway   the HTTP gateway that invokes functions for web callers
//	invoker   runs the functions
//	cadence   polls Cadence for the activities and workflows bound to functions
//
// The default, control,gateway,invoker, is a whole installation in one
// process. An installation that runs functions apart from its APIs starts
// one kind of process with --roles invoker and another with --roles
// control,gateway, and tells the second where the first is
// (cs_invoker_pool.url).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/frontend"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/roles/control"
	"github.com/osvaldoandrade/sous/internal/roles/gateway"
	"github.com/osvaldoandrade/sous/internal/roles/invoker"
	"github.com/osvaldoandrade/sous/internal/roles/poller"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/tikti"
	"github.com/osvaldoandrade/sous/internal/version"
	"github.com/osvaldoandrade/sous/internal/worker"
)

const defaultRoles = roles.Control + "," + roles.Gateway + "," + roles.Invoker

func main() {
	// The cs-python runtime starts this program again to close each
	// interpreter off in namespaces of its own: such a process builds the
	// interpreter's view of the system and becomes the interpreter.
	python.RunIfSandbox()
	// An invoker starts this program again for each function it runs. Such
	// a process runs its one function, on the runtimes of this program, and
	// ends here.
	worker.RunIfChild(newRuntimes)
	// The code of functions runs as the same user as this process, and must
	// not read its credentials or its pipes through /proc.
	worker.Protect()

	var configPath, rolesFlag string
	var showVersion bool
	flag.StringVar(&configPath, "config", "config.yaml", "Path to config YAML")
	flag.StringVar(&rolesFlag, "roles", defaultRoles, "Jobs this process does, comma separated: control, gateway, invoker, cadence")
	flag.BoolVar(&showVersion, "version", false, "Print the version and exit")
	flag.Parse()
	if showVersion {
		fmt.Println("cs-server", version.Get())
		return
	}
	if err := run(configPath, rolesFlag); err != nil {
		fmt.Fprintln(os.Stderr, "cs-server:", err)
		os.Exit(1)
	}
}

func run(configPath, rolesFlag string) error {
	wanted, err := parseRoles(rolesFlag)
	if err != nil {
		return err
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	// The first signal asks the roles to stop: they take no new work and let
	// what is in flight finish. A second one ends the process at once.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		stop()
	}()

	// The worker bindings of a tenant keep to the Cadence domains the
	// configuration gives it.
	deps := roles.Deps{Config: cfg, Metrics: newMetrics(cfg), Runtimes: newRuntimes, CadenceDomains: cfg.CSCadencePoller.TenantDomains}
	tracing, endTracing, err := newTracing(ctx, cfg, wanted)
	if err != nil {
		return err
	}
	// The last spans are sent once the roles stopped.
	defer endTracing()
	deps.Tracing = tracing
	if deps.Store, err = newPersistence(cfg); err != nil {
		return err
	}
	defer closeOnExit("the storage", deps.Store)
	keepReading(&deps)
	if deps.Secrets, err = newSecrets(cfg); err != nil {
		return err
	}
	defer closeOnExit("the secrets provider", deps.Secrets)
	traced := append(carryTrace(tracing), linkTenantTopics(tracing, cfg.Tracing())...)
	if deps.Broker, err = newMessaging(cfg, deps.Secrets, traced...); err != nil {
		return err
	}
	defer closeOnExit("the queue", deps.Broker)
	if deps.AuthN, err = newAuthN(cfg); err != nil {
		return err
	}
	if deps.Installation, err = invoke.NewInstallation(cfg, newAuthN); err != nil {
		return err
	}
	cadenceFrontend, err := frontend.NewFromConfig(cfg)
	if err != nil {
		return err
	}
	if cadenceFrontend != nil {
		defer closeOnExit("the cadence frontend", cadenceFrontend)
		deps.Cadence = cadenceFrontend
		deps.CadenceHeartbeats = cadence.NewHeartbeats(cadenceFrontend, cfg.CSCadencePoller.Heartbeat.MaxPerSecond, nil)
		deps.CadenceWorkflows = cadenceFrontend
	}

	// The roles that have a caller waiting run functions on the invoker of
	// this process, or reach one in another process.
	var executor *invoker.Executor
	if slices.Contains(wanted, roles.Invoker) {
		// The activations the recorder holds are written once the roles
		// stopped, and before the storage closes.
		recorder := newRecorder(deps)
		defer drainOnExit(ctx, recorder, drainTimeout)
		deps.Recorder = recorder
		if executor, err = invoker.New(deps); err != nil {
			return err
		}
		deps.Invoker = executor
	} else {
		if deps.Invoker, err = remoteInvoker(cfg, deps.Installation, tracing); err != nil {
			return err
		}
	}

	run := map[string]func(context.Context) error{
		roles.Control: func(ctx context.Context) error { return control.Run(ctx, deps) },
		roles.Gateway: func(ctx context.Context) error { return gateway.Run(ctx, deps) },
		roles.Cadence: func(ctx context.Context) error { return poller.Run(ctx, deps) },
	}
	if executor != nil {
		run[roles.Invoker] = executor.Run
	}
	fmt.Fprintf(os.Stderr, "cs-server %s: roles %s\n", version.Get(), strings.Join(wanted, ","))

	// The first role to fail stops the others, and the process with them:
	// whatever restarts it finds every role again.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		running sync.WaitGroup
		mu      sync.Mutex
		failed  error
	)
	start := func(what string, serve func(context.Context) error) {
		running.Add(1)
		go func() {
			defer running.Done()
			if err := serve(ctx); err != nil && !errors.Is(err, context.Canceled) {
				mu.Lock()
				failed = errors.Join(failed, fmt.Errorf("%s: %w", what, err))
				mu.Unlock()
				cancel()
			}
		}()
	}
	if cfg.MetricsAddr() != "" {
		start("server.metrics.addr", func(ctx context.Context) error { return roles.ServeMetrics(ctx, deps) })
	}
	for _, name := range wanted {
		start("role "+name, run[name])
	}
	running.Wait()
	return failed
}

// newMetrics builds the measurements the process serves at /metrics, with
// the labels server.metrics asks for.
func newMetrics(cfg config.Config) *observability.Metrics {
	var opts []observability.MetricsOption
	if cfg.Server.Metrics.FunctionLabels {
		opts = append(opts, observability.WithFunctionLabels())
	}
	return observability.NewMetrics(opts...)
}

// closeOnExit closes a service the process opened, as the process ends. A
// close that fails is reported, and the process ends all the same.
func closeOnExit(what string, service interface{ Close() error }) {
	if err := service.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "cs-server: closing %s: %v\n", what, err)
	}
}

// parseRoles reads the --roles flag.
func parseRoles(flag string) ([]string, error) {
	known := []string{roles.Control, roles.Gateway, roles.Invoker, roles.Cadence}
	var wanted []string
	for _, name := range strings.Split(flag, ",") {
		name = strings.ToLower(strings.TrimSpace(name))
		switch {
		case name == "":
		case !slices.Contains(known, name):
			return nil, fmt.Errorf("unknown role %q in --roles; the roles are %s", name, strings.Join(known, ", "))
		case !slices.Contains(wanted, name):
			wanted = append(wanted, name)
		}
	}
	if len(wanted) == 0 {
		return nil, fmt.Errorf("--roles names no role; the roles are %s", strings.Join(known, ", "))
	}
	return wanted, nil
}

// remoteInvoker reaches the invoker role of another process.
func remoteInvoker(cfg config.Config, installation *invoke.Installation, tracing *observability.Tracing) (invoke.Invoker, error) {
	url := strings.TrimSpace(cfg.CSInvokerPool.URL)
	if url == "" {
		return nil, errors.New("this process does not have the invoker role, so it needs cs_invoker_pool.url: the address of the processes that have it")
	}
	// One connection per invocation in flight.
	return &invoke.Remote{URL: url, Client: tikti.NewHTTPClient(256), Token: installation.Token, Tracing: tracing}, nil
}
