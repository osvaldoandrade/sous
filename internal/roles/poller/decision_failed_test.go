package poller

import (
	"context"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/workflow"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// workflowStore serves one version of a workflow function whose bundle is
// raw, as change leaves the version.
func workflowStore(raw []byte, change func(*domain.Version)) *testutil.FakePersistence {
	return &testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			v := domain.Version{SHA256: bundleSHA(raw), Config: domain.VersionConfig{Authz: domain.VersionAuthz{InvokeCadenceRoles: []string{"role:cadence"}}}}
			if change != nil {
				change(&v)
			}
			return v, nil
		},
		GetBundleFn: func(context.Context, string, string, string, string) ([]byte, error) { return raw, nil },
	}
}

// answered runs a decision task of the workflow type Flow through the poller
// and returns how Cadence was answered: the decisions of a completion, or
// the details of a failure.
func answered(t *testing.T, store *testutil.FakePersistence, task *cadence.DecisionTask) (decisions []cadence.Decision, failure string) {
	t.Helper()
	completed := false
	client := &fakeCadenceClient{
		respondDecisionFn: func(_ context.Context, _ []byte, d []cadence.Decision) error {
			decisions, completed = d, true
			return nil
		},
		failDecisionFn: func(_ context.Context, _, details []byte) error {
			failure = string(details)
			return nil
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	binding := domain.WorkerBinding{
		Tenant: "t1", Namespace: "n1", Name: "flows", Kind: domain.CadenceBindingKindWorkflow,
		ActivityMap: map[string]domain.Ref{"Flow": {Function: "flow", Alias: "prod"}},
	}
	task.TaskToken, task.WorkflowType = []byte("dtok"), "Flow"
	p.answerDecision(t.Context(), binding, &workflow.Executor{}, task)
	if completed == (failure != "") {
		t.Fatalf("the task was answered completed=%v and failed with %q", completed, failure)
	}
	return decisions, failure
}

// A workflow function that throws answers its decision task as failed, with
// what it threw, so that Cadence tries the decision again.
func TestAWorkflowThatThrowsFailsItsDecisionTask(t *testing.T) {
	raw := buildWorkflowBundle(t, `export default async function() { throw new Error("a bug in the workflow") }`)
	if _, failure := answered(t, workflowStore(raw, nil), &cadence.DecisionTask{}); !strings.Contains(failure, "a bug in the workflow") {
		t.Fatalf("failed with %q", failure)
	}
}

// The bundle of a workflow runs only when it matches the digest of its
// version and, for a signed version, while its signature verifies, as the
// invoker checks the bundles of activities.
func TestTheBundleOfAWorkflowIsVerified(t *testing.T) {
	raw := buildWorkflowBundle(t, `export default function() { return "ran" }`)
	if decisions, _ := answered(t, workflowStore(raw, nil), &cadence.DecisionTask{}); len(decisions) == 0 || decisions[len(decisions)-1].Type != cadence.DecisionCompleteWorkflowExecution {
		t.Fatalf("a verified workflow decided %+v", decisions)
	}
	tampered := workflowStore(raw, func(v *domain.Version) { v.SHA256 = bundleSHA([]byte("another bundle")) })
	if _, failure := answered(t, tampered, &cadence.DecisionTask{}); !strings.Contains(failure, "bundle sha mismatch") {
		t.Fatalf("a bundle that does not match its digest: %q", failure)
	}
	signed := workflowStore(raw, func(v *domain.Version) {
		v.Signature = &domain.BundleSignature{KID: "k1", Algorithm: "ed25519", Sig: []byte("not a signature")}
	})
	signed.GetSigningKeyByKIDFn = func(context.Context, string, string) (domain.SigningKey, error) {
		return domain.SigningKey{}, persistence.NotFound("signing key")
	}
	if _, failure := answered(t, signed, &cadence.DecisionTask{}); !strings.Contains(failure, "workflow bundle refused") {
		t.Fatalf("a signature that does not verify: %q", failure)
	}
}

// A function that is not a workflow, which the determinism linter never
// checked, does not run as one.
func TestAnActivityFunctionDoesNotRunAsAWorkflow(t *testing.T) {
	raw := buildWorkflowBundle(t, `export default function() { return "ran" }`)
	activity := strings.Replace(string(raw), `"cadence":{"kind":"workflow"}`, `"cadence":{"kind":"activity"}`, 1)
	if activity == string(raw) {
		t.Fatal("the manifest of the test bundle has no cadence kind")
	}
	if _, failure := answered(t, workflowStore([]byte(activity), nil), &cadence.DecisionTask{}); !strings.Contains(failure, "is not a workflow") {
		t.Fatalf("an activity function as a workflow: %q", failure)
	}
}
