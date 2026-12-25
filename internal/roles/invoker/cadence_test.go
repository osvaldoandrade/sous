package invoker

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

type heartbeatRecorder struct{}

func (heartbeatRecorder) RecordActivityTaskHeartbeat(context.Context, []byte, []byte) (bool, error) {
	return false, nil
}

// The functions the invoker runs record their heartbeats through the Cadence
// heartbeats of the process, inside the invoker and in processes of their
// own alike.
func TestTheInvokerGivesFunctionsTheCadenceHeartbeats(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	cfg.CSInvokerPool.Isolation.Mode = config.IsolationNone
	installation, err := invoke.NewInstallation(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wiring runtime.Wiring
	heartbeats := heartbeatRecorder{}
	deps := roles.Deps{
		Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil), Installation: installation,
		CadenceHeartbeats: heartbeats,
		Runtimes: func(w runtime.Wiring) *runtime.Registry {
			wiring = w
			return testRuntimes(w)
		},
	}
	e, err := New(deps)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if wiring.Cadence != heartbeats {
		t.Fatalf("the runtimes record heartbeats through %T, not the process's Cadence heartbeats", wiring.Cadence)
	}
}

// workflowsFrontend is the workflow API of a Cadence frontend that answers
// every call, and keeps the domains of the descriptions it is asked for.
type workflowsFrontend struct {
	described []string
}

func (w *workflowsFrontend) StartWorkflow(context.Context, domain.WorkflowStart) (domain.WorkflowRun, error) {
	return domain.WorkflowRun{}, nil
}

func (w *workflowsFrontend) SignalWorkflow(context.Context, domain.WorkflowSignal) error { return nil }

func (w *workflowsFrontend) SignalWithStartWorkflow(context.Context, domain.WorkflowSignalWithStart) (domain.WorkflowRun, error) {
	return domain.WorkflowRun{}, nil
}

func (w *workflowsFrontend) QueryWorkflow(context.Context, domain.WorkflowQuery) ([]byte, error) {
	return nil, nil
}

func (w *workflowsFrontend) CancelWorkflow(context.Context, domain.WorkflowCancel) error { return nil }

func (w *workflowsFrontend) TerminateWorkflow(context.Context, domain.WorkflowTerminate) error {
	return nil
}

func (w *workflowsFrontend) DescribeWorkflow(_ context.Context, run domain.WorkflowRef) (domain.WorkflowDescription, error) {
	w.described = append(w.described, run.Domain)
	return domain.WorkflowDescription{}, nil
}

func (w *workflowsFrontend) WorkflowResult(context.Context, domain.WorkflowRef) ([]byte, error) {
	return nil, nil
}

// The functions the invoker runs reach the workflow API of the Cadence of
// the process on the domains cs_cadence_poller.tenant_domains gives their
// tenant, and on no other; an invoker without Cadence gives them none.
func TestTheInvokerGivesFunctionsTheWorkflowsOfTheirTenant(t *testing.T) {
	newExecutor := func(frontend *workflowsFrontend) runtime.Wiring {
		cfg := config.Config{}
		cfg.Plugins.Messaging.CodeQ.Credential = "key"
		cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
		cfg.CSInvokerPool.Isolation.Mode = config.IsolationNone
		cfg.CSCadencePoller.TenantDomains = domain.CadenceDomains{"acme": {"orders"}, "globex": {"shipping"}}
		installation, err := invoke.NewInstallation(cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		var wiring runtime.Wiring
		deps := roles.Deps{
			Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil), Installation: installation,
			Runtimes: func(w runtime.Wiring) *runtime.Registry {
				wiring = w
				return testRuntimes(w)
			},
		}
		if frontend != nil {
			deps.CadenceWorkflows = frontend
		}
		e, err := New(deps)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(e.Close)
		return wiring
	}
	frontend := &workflowsFrontend{}
	wiring := newExecutor(frontend)
	if wiring.Workflows == nil {
		t.Fatal("the runtimes reach no Cadence")
	}
	if _, err := wiring.Workflows.DescribeWorkflow(t.Context(), "acme", domain.WorkflowRef{Domain: "orders", WorkflowID: "w"}); err != nil {
		t.Fatalf("a domain of the tenant was refused: %v", err)
	}
	if _, err := wiring.Workflows.DescribeWorkflow(t.Context(), "acme", domain.WorkflowRef{Domain: "shipping", WorkflowID: "w"}); err == nil {
		t.Fatal("a domain of another tenant reached Cadence")
	}
	if len(frontend.described) != 1 || frontend.described[0] != "orders" {
		t.Fatalf("Cadence described %v", frontend.described)
	}
	if without := newExecutor(nil); without.Workflows != nil {
		t.Fatalf("an invoker without Cadence gives its runtimes %T", without.Workflows)
	}
}
