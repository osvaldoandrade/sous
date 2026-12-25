package hostservices

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// frontend is the workflow API of a Cadence frontend for the tests: it keeps
// the calls it is given, by method, and answers with err.
type frontend struct {
	mu    sync.Mutex
	calls []string
	waits []time.Duration
	err   error
}

func (f *frontend) seen(call string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
	return f.err
}

func (f *frontend) StartWorkflow(_ context.Context, start domain.WorkflowStart) (domain.WorkflowRun, error) {
	return domain.WorkflowRun{WorkflowID: start.WorkflowID, RunID: "run-1"}, f.seen("start " + start.Domain)
}

func (f *frontend) SignalWorkflow(_ context.Context, signal domain.WorkflowSignal) error {
	return f.seen("signal " + signal.Domain)
}

func (f *frontend) SignalWithStartWorkflow(_ context.Context, start domain.WorkflowSignalWithStart) (domain.WorkflowRun, error) {
	return domain.WorkflowRun{WorkflowID: start.WorkflowID, RunID: "run-2"}, f.seen("signal with start " + start.Domain)
}

func (f *frontend) QueryWorkflow(_ context.Context, query domain.WorkflowQuery) ([]byte, error) {
	return []byte(`"answer"`), f.seen("query " + query.Domain)
}

func (f *frontend) CancelWorkflow(_ context.Context, cancel domain.WorkflowCancel) error {
	return f.seen("cancel " + cancel.Domain)
}

func (f *frontend) TerminateWorkflow(_ context.Context, terminate domain.WorkflowTerminate) error {
	return f.seen("terminate " + terminate.Domain)
}

func (f *frontend) DescribeWorkflow(_ context.Context, run domain.WorkflowRef) (domain.WorkflowDescription, error) {
	return domain.WorkflowDescription{WorkflowID: run.WorkflowID}, f.seen("describe " + run.Domain)
}

func (f *frontend) WorkflowResult(ctx context.Context, run domain.WorkflowRef) ([]byte, error) {
	deadline, ok := ctx.Deadline()
	f.mu.Lock()
	if ok {
		f.waits = append(f.waits, time.Until(deadline))
	}
	f.mu.Unlock()
	return []byte(`{"total":9}`), f.seen("result " + run.Domain)
}

// workflowCalls makes every call of w for tenant on cadenceDomain, and
// returns what each failed with, by its name.
func workflowCalls(w Workflows, tenant, cadenceDomain string) map[string]error {
	ctx := context.Background()
	ref := domain.WorkflowRef{Domain: cadenceDomain, WorkflowID: "order-7"}
	start := domain.WorkflowStart{Domain: cadenceDomain, WorkflowID: "order-7", WorkflowType: "T", TaskList: "tl", ExecutionStartToCloseTimeoutSeconds: 60}
	_, started := w.StartWorkflow(ctx, tenant, start)
	_, signaledWithStart := w.SignalWithStartWorkflow(ctx, tenant, domain.WorkflowSignalWithStart{WorkflowStart: start, SignalName: "s"})
	_, queried := w.QueryWorkflow(ctx, tenant, domain.WorkflowQuery{WorkflowRef: ref, QueryType: "q"})
	_, described := w.DescribeWorkflow(ctx, tenant, ref)
	_, result := w.WorkflowResult(ctx, tenant, ref, time.Second)
	return map[string]error{
		"start": started, "signal": w.SignalWorkflow(ctx, tenant, domain.WorkflowSignal{WorkflowRef: ref, SignalName: "s"}),
		"signal with start": signaledWithStart, "query": queried,
		"cancel":    w.CancelWorkflow(ctx, tenant, domain.WorkflowCancel{WorkflowRef: ref}),
		"terminate": w.TerminateWorkflow(ctx, tenant, domain.WorkflowTerminate{WorkflowRef: ref, Details: json.RawMessage(`1`)}),
		"describe":  described, "result": result,
	}
}

// Cadence knows no tenants: the calls of the functions of a tenant reach it
// for the domains the configuration gives the tenant, and for no other,
// whatever the manifest of the function says. A call to another domain is
// refused with CS_RUNTIME_CAPABILITY_DENIED, naming the domain and the
// tenant, and Cadence is not asked.
func TestTheWorkflowsOfATenantAreThoseOfItsDomains(t *testing.T) {
	domains := domain.CadenceDomains{"acme": {"orders", "billing"}, "globex": {"shipping"}}
	f := &frontend{}
	w := NewWorkflows(f, domains)
	for call, err := range workflowCalls(w, "acme", "billing") {
		if err != nil {
			t.Errorf("%s on a domain of the tenant failed: %v", call, err)
		}
	}
	if len(f.calls) != 8 {
		t.Fatalf("Cadence was asked %q", f.calls)
	}
	for name, tc := range map[string]struct{ tenant, domain, says string }{
		"a domain of another tenant": {"acme", "shipping", `the Cadence domain "shipping" is not one of the domains of tenant acme (cs_cadence_poller.tenant_domains)`},
		"a domain of no tenant":      {"acme", "payments", `the Cadence domain "payments" is not one of the domains of tenant acme`},
		"a tenant without domains":   {"initech", "orders", `the Cadence domain "orders" is not one of the domains of tenant initech`},
		"no tenant":                  {"", "orders", "a call to Cadence requires a tenant"},
	} {
		t.Run(name, func(t *testing.T) {
			f := &frontend{}
			for call, err := range workflowCalls(NewWorkflows(f, domains), tc.tenant, tc.domain) {
				var coded *cserrors.CSError
				if !errors.As(err, &coded) || coded.Code != cserrors.CSRuntimeCapDenied || !strings.Contains(coded.Message, tc.says) {
					t.Errorf("%s = %v, want %s saying %q", call, err, cserrors.CSRuntimeCapDenied, tc.says)
				}
			}
			if len(f.calls) > 0 {
				t.Fatalf("Cadence was asked %q", f.calls)
			}
		})
	}
	if _, err := NewWorkflows(&frontend{}, nil).DescribeWorkflow(context.Background(), "acme", domain.WorkflowRef{Domain: "orders", WorkflowID: "w"}); err == nil {
		t.Fatal("a configuration without domains let a tenant use one")
	}
}

// What Cadence answers and fails with reaches the caller as it is; a wait for
// a result keeps to the wait it is given.
func TestTheWorkflowsPassOnWhatCadenceAnswers(t *testing.T) {
	failure := cserrors.New(cserrors.CSNotFound, "Workflow execution already completed.")
	f := &frontend{err: failure}
	w := NewWorkflows(f, domain.CadenceDomains{"acme": {"orders"}})
	for call, err := range workflowCalls(w, "acme", "orders") {
		if !errors.Is(err, failure) {
			t.Errorf("%s failed with %v, not with what Cadence failed with", call, err)
		}
	}
	f.err = nil
	result, err := w.WorkflowResult(context.Background(), "acme", domain.WorkflowRef{Domain: "orders", WorkflowID: "w"}, 2*time.Second)
	if err != nil || string(result) != `{"total":9}` {
		t.Fatalf("result = %s, %v", result, err)
	}
	if wait := f.waits[len(f.waits)-1]; wait > 2*time.Second || wait < time.Second {
		t.Fatalf("the result was waited for %v, not the 2s given", wait)
	}
}
