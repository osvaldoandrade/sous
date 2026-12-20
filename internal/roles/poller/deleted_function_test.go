package poller

import (
	"context"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/workflow"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// A workflow runs in the poller itself, not through the invoker, so the
// poller is the one that must not run a deleted function.
func TestTheWorkflowOfADeletedFunctionDoesNotRun(t *testing.T) {
	deletedAt := time.Now().UnixMilli()
	bundleReads := 0
	bundle := buildWorkflowBundle(t, `export default function(input, ctx) {
		return { statusCode: 200, body: cs.cadence.scheduleActivity("EchoActivity", {}) };
	}`)
	store := &testutil.FakePersistence{
		GetFunctionFn: func(_ context.Context, tenant, namespace, name string) (domain.Function, error) {
			return domain.Function{Tenant: tenant, Namespace: namespace, Name: name, DeletedAtMS: &deletedAt}, nil
		},
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{Config: domain.VersionConfig{Authz: domain.VersionAuthz{InvokeCadenceRoles: []string{"role:cadence"}}}}, nil
		},
		GetBundleFn: func(context.Context, string, string, string, string) ([]byte, error) {
			bundleReads++
			return bundle, nil
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, &fakeCadenceClient{})
	binding := domain.WorkerBinding{Tenant: "t1", Namespace: "n1", Name: "wf", Kind: domain.CadenceBindingKindWorkflow,
		ActivityMap: map[string]domain.Ref{"EchoWorkflow": {Function: "echo-wf", Alias: "prod"}}}
	principal := domain.Principal{Sub: "sp:cs-cadence-poller", Roles: []string{"role:cadence"}}
	decisions := p.runWorkflowDecision(context.Background(), binding, principal, &workflow.Executor{},
		&cadence.DecisionTask{TaskToken: []byte("t"), WorkflowType: "EchoWorkflow"})
	if len(decisions) != 0 || bundleReads != 0 {
		t.Fatalf("the workflow of a deleted function made %d decisions and its bundle was read %d times", len(decisions), bundleReads)
	}
}
