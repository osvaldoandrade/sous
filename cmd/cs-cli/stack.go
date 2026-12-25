package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence/frontend"
	"github.com/osvaldoandrade/sous/internal/cli"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/hostservices"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging/codeq"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/vault"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// This file is where cs chooses the adapters of the services that cs fn
// test --stack reaches, by the drivers the configuration of the server
// names, as cmd/cs-server/plugins.go does for the server. Nothing else that
// cs links imports a concrete adapter (internal/archtest holds it to that).

// stackTimeout bounds how long cs waits for the services of a stack to say
// that they are there, before it runs a function on them.
const stackTimeout = 20 * time.Second

// stack opens the services of the Sous installation whose server the file
// configFile configures, as a function of tenant reaches them: the storage
// and the queue the file names, and the Cadence it names, if any, on the
// domains it gives the tenant, behind the adapters the invoker gives its own
// runtimes, with the sizes the file cuts an outcome to, the scratch
// directory it gives a cs-python interpreter and the egress policy the
// tenant stored. A request of the function is refused a private
// address as the invoker refuses it: the wiring says nothing else. A file
// that names no Cadence leaves the runtimes without it, which fails the calls
// of the function to Cadence with CS_CADENCE_UNAVAILABLE.
//
// It fails with a *cli.StackConfigError when the file is not a
// configuration it can use, before anything is asked of a service, and
// with another error when the storage or the queue does not answer as the
// server of the installation needs them to.
func stack(ctx context.Context, configFile, tenant string) (_ cli.StackServices, err error) {
	cfg, err := config.Load(configFile)
	if err != nil {
		return cli.StackServices{}, &cli.StackConfigError{Err: err}
	}
	var opened closers
	defer func() {
		if err != nil {
			_ = opened.Close()
		}
	}()
	store, err := newPersistence(cfg)
	if err != nil {
		return cli.StackServices{}, &cli.StackConfigError{Err: err}
	}
	opened = append(opened, store)
	tenantSecrets, err := newSecrets(cfg)
	if err != nil {
		return cli.StackServices{}, &cli.StackConfigError{Err: err}
	}
	opened = append(opened, tenantSecrets)
	queue, err := newMessaging(cfg, tenantSecrets)
	if err != nil {
		return cli.StackServices{}, &cli.StackConfigError{Err: err}
	}
	opened = append(opened, queue)
	cadence, err := frontend.NewFromConfig(cfg)
	if err != nil {
		return cli.StackServices{}, &cli.StackConfigError{Err: err}
	}
	var workflows runtime.CadenceWorkflows
	if cadence != nil {
		opened = append(opened, cadence)
		workflows = hostservices.NewWorkflows(cadence, cfg.CSCadencePoller.TenantDomains)
	}

	matcher, err := ask(ctx, cfg, store, queue, tenant)
	if err != nil {
		return cli.StackServices{}, err
	}
	limits := cfg.CSInvokerPool.Limits
	return cli.StackServices{
		Wiring: runtime.Wiring{
			KV:             hostservices.NewKV(store),
			CodeQ:          hostservices.NewPublisher(queue, cfg),
			Workflows:      workflows,
			MaxResultBytes: limits.MaxResultBytes, MaxErrorBytes: limits.MaxErrorBytes, MaxLogBytes: limits.MaxLogBytes,
			PythonScratchMB: limits.PythonScratchMB,
		},
		Egress: matcher,
		Close:  opened.Close,
	}, nil
}

// ask finds out, within stackTimeout, whether the storage and the queue
// answer, as the readiness of a server does, and reads what the
// installation holds the requests of the functions of tenant to. A command
// that was ended meanwhile fails with the end of ctx.
func ask(ctx context.Context, cfg config.Config, store persistence.Provider, queue messaging.Provider, tenant string) (*egress.Matcher, error) {
	asking, cancel := context.WithTimeout(ctx, stackTimeout)
	defer cancel()
	unanswered := func(what string, err error) error {
		if ended := ctx.Err(); ended != nil {
			return ended
		}
		return fmt.Errorf("%s: %w", what, err)
	}
	if err := store.Ping(asking); err != nil {
		return nil, unanswered("the storage at "+cfg.Plugins.Persistence.CefasDB.Addr, err)
	}
	if err := queue.Ping(asking); err != nil {
		return nil, unanswered("the queue at "+cfg.Plugins.Messaging.CodeQ.BaseURL, err)
	}
	matcher, err := egressOf(asking, store, tenant)
	if err != nil {
		return nil, unanswered("the egress policy of tenant "+tenant, err)
	}
	return matcher, nil
}

// egressOf is what the installation holds the requests of the functions of
// tenant to, as the invoker applies the egress policy the tenant stored:
// nothing for a tenant without a policy, and a refusal of every host for a
// policy that cannot be compiled.
func egressOf(ctx context.Context, store persistence.Provider, tenant string) (*egress.Matcher, error) {
	stored, err := store.GetEgressPolicy(ctx, tenant)
	if errors.Is(err, domain.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	policy, _ := hostservices.Egress(stored)
	return hostservices.EgressMatcher(policy), nil
}

// closers are the services a run opened, in the order it opened them.
type closers []io.Closer

// Close closes the services, the last one opened first, and reports every
// close that failed.
func (c closers) Close() error {
	var failed error
	for _, service := range slices.Backward(c) {
		failed = errors.Join(failed, service.Close())
	}
	return failed
}

// newPersistence builds the storage named by plugins.persistence.driver.
func newPersistence(cfg config.Config) (persistence.Provider, error) {
	switch driver := cfg.Plugins.Persistence.Driver; driver {
	case "cefasdb":
		return cefasdb.NewFromConfig(cfg)
	default:
		return nil, fmt.Errorf("persistence plugin not found: %s", driver)
	}
}

// newSecrets builds the secrets provider named by plugins.secrets.driver.
func newSecrets(cfg config.Config) (secrets.Provider, error) {
	switch driver := cfg.Plugins.Secrets.Driver; driver {
	case "memory":
		return memory.NewFromConfig(cfg)
	case "vault":
		return vault.NewFromConfig(cfg)
	default:
		return nil, fmt.Errorf("secrets plugin not found: %s", driver)
	}
}

// newMessaging builds the queue named by plugins.messaging.driver. codeQ
// reads the credentials of tenants from tenantSecrets.
func newMessaging(cfg config.Config, tenantSecrets secrets.Provider) (messaging.Provider, error) {
	switch driver := cfg.Plugins.Messaging.Driver; driver {
	case "codeq":
		return codeq.NewFromConfig(cfg, tenantSecrets)
	default:
		return nil, fmt.Errorf("messaging plugin not found: %s", driver)
	}
}
