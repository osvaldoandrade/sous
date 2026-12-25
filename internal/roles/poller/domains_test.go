package poller

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// answeredByTheLoop runs one decision task of the workflow type Flow, in the
// domain orders, through the poll loop of a workflow binding of the tenant
// t1, and returns how the loop answered it: the decisions of a completion,
// or the details of a failure.
func answeredByTheLoop(t *testing.T, tenantDomains domain.CadenceDomains, source string) (decisions []cadence.Decision, failure string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var polled atomic.Bool
	answered := make(chan struct{})
	client := &fakeCadenceClient{
		pollDecisionFn: func(ctx context.Context, _, _, _ string) (*cadence.DecisionTask, error) {
			if polled.Swap(true) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &cadence.DecisionTask{TaskToken: []byte("dtok"), Domain: "orders", WorkflowType: "Flow", WorkflowID: "wf-1", RunID: "run-1"}, nil
		},
		respondDecisionFn: func(_ context.Context, _ []byte, d []cadence.Decision) error {
			decisions = d
			close(answered)
			return nil
		},
		failDecisionFn: func(_ context.Context, _, details []byte) error {
			failure = string(details)
			close(answered)
			return nil
		},
	}
	p := newTestPoller(workflowStore(buildWorkflowBundle(t, source), nil), &testutil.FakeMessaging{}, client)
	p.domains = tenantDomains
	binding := domain.WorkerBinding{
		Tenant: "t1", Namespace: "n1", Name: "flows", Domain: "orders", Tasklist: "tl", Kind: domain.CadenceBindingKindWorkflow,
		ActivityMap: map[string]domain.Ref{"Flow": {Function: "flow", Alias: "prod"}},
	}
	go p.pollDecisionLoop(ctx, binding, make(chan struct{}, 1))
	receive(t, answered, "the answer to the decision task")
	return decisions, failure
}

// A workflow names a domain other than its run's only when the tenant of
// its binding owns it (cs_cadence_poller.tenant_domains): Cadence knows no
// tenants, and would start a child, or deliver a signal or a cancel request,
// in a domain of another tenant.
func TestAWorkflowNamesOnlyTheDomainsOfItsTenant(t *testing.T) {
	tenantDomains := domain.CadenceDomains{"t1": {"orders", "billing"}, "t2": {"shipping"}}
	for _, tc := range []struct {
		domain string
		owned  bool
	}{
		{"orders", true},
		{"billing", true},
		{"shipping", false},
		{"unlisted", false},
	} {
		t.Run(tc.domain, func(t *testing.T) {
			decisions, failure := answeredByTheLoop(t, tenantDomains,
				`export default function() { return cs.workflow.signalExternal("peer", "", "ping", null, { domain: "`+tc.domain+`" }) }`)
			if !tc.owned {
				if want := `the domain "` + tc.domain + `" is not one this workflow may use`; !strings.Contains(failure, want) {
					t.Fatalf("the decision task failed with %q, want %q", failure, want)
				}
				return
			}
			// The first decision of a run starts with the marker of its
			// version.
			if len(decisions) != 2 || decisions[0].RecordMarker == nil || decisions[1].SignalExternalWorkflowExecution == nil ||
				decisions[1].SignalExternalWorkflowExecution.Domain != tc.domain {
				t.Fatalf("decisions = %+v (failure %q), want the marker of the version and a signal to the domain %s", decisions, failure, tc.domain)
			}
		})
	}
	// A tenant the configuration leaves out reaches the domain of its runs
	// alone.
	if _, failure := answeredByTheLoop(t, nil, `export default function() { return cs.workflow.executeChild("Child", null, { domain: "billing" }) }`); !strings.Contains(failure, `the domain "billing"`) {
		t.Fatalf("without tenant domains, another domain = %q", failure)
	}
}
