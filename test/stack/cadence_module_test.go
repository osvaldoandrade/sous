//go:build stack && cadence

package stack

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// publishCadenceWasm publishes module as a cs-wasm function that the poller
// may run as an activity (its invoke_cadence_roles names role:cadence), for
// timeoutMS at the most.
func (in *installation) publishCadenceWasm(name string, module []byte, timeoutMS int) {
	in.t.Helper()
	encode := base64.StdEncoding.EncodeToString
	in.api(http.StatusCreated, http.MethodPost, "/namespaces/default/functions", map[string]any{"name": name, "runtime": "cs-wasm", "entry": "module.wasm"}, nil)
	manifest := fmt.Sprintf(`{"schema":"cs.function.script.v1","runtime":"cs-wasm","entry":"module.wasm","handler":"default",
 "limits":{"timeoutMs":%d,"memoryMb":64,"maxConcurrency":4},
 "capabilities":{"kv":{"prefixes":["e2e:"],"ops":["get","set","del"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}}}`, timeoutMS)
	var draft struct {
		ID string `json:"draft_id"`
	}
	in.api(http.StatusOK, http.MethodPut, in.functionPath(name)+"/draft", map[string]any{
		"files": map[string]string{"module.wasm": encode(module), "manifest.json": encode([]byte(manifest))},
	}, &draft)
	in.api(http.StatusCreated, http.MethodPost, in.functionPath(name)+"/versions", map[string]any{
		"draft_id": draft.ID, "alias": "prod",
		"config": map[string]any{"timeout_ms": timeoutMS, "max_concurrency": 4, "authz": map[string]any{
			"invoke_cadence_roles": []string{"role:cadence"},
		}},
	}, nil)
}

// canceledStatus is the status of cs_cadence_heartbeat once the workflow
// asked to cancel the activity: CS_ERR_CANCELED of spec/wasm/cs_host.h.
const canceledStatus = -4

// beatingModule is a cs-wasm module that sends heartbeats with details until
// one answers that the workflow asked to cancel the activity, and then ends
// with that failure through cs_fail_last. A heartbeat that could not be
// recorded does not stop it: the next one may be.
func beatingModule(details string) []byte {
	i32 := wasmmod.I32
	return wasmmod.Module{
		Imports: []wasmmod.Import{
			{Name: "cs_cadence_heartbeat", Params: []wasmmod.ValueType{i32, i32}, Results: []wasmmod.ValueType{i32}},
			{Name: "cs_fail_last"},
		},
		Data: []byte(details),
		Handle: slices.Concat(
			[]byte{0x03, 0x40}, // loop
			wasmmod.I32Const(0), wasmmod.I32Const(int32(len(details))), wasmmod.Call(0),
			wasmmod.I32Const(canceledStatus),
			[]byte{0x47, 0x0d, 0x00}, // i32.ne; br_if 0: not canceled, so once more
			[]byte{0x0b},             // end
			wasmmod.Call(1), wasmmod.ReturnEmpty,
		),
	}.Build()
}

// A cs-wasm function runs as an activity as a cs-js one does: the heartbeats
// it sends with cs_cadence_heartbeat reach Cadence with the details the
// module passed, and when the workflow requests the cancellation of the
// activity the next heartbeat tells the module, which ends with cs_fail_last,
// and the poller answers the activity as canceled. In a function process of
// its own, where the heartbeats cross the pipe to the invoker, and inside the
// invoker.
func TestCadenceCancelsAWebAssemblyActivity(t *testing.T) {
	for mode, setups := range map[string][]setup{"a process per function": {withCadence}, "in the invoker": {withCadence, inPlace}} {
		t.Run(mode, func(t *testing.T) { cancelAWebAssemblyActivity(t, install(t, setups...)) })
	}
}

func cancelAWebAssemblyActivity(t *testing.T, in *installation) {
	c := newCadenceTest(t)
	function, acts, decider := unique("cad-wasm"), unique("acts"), unique("decide")
	in.publishCadenceWasm(function, beatingModule(`{"beating": "wasm"}`), 30_000)
	in.bind(unique("w-wasm"), acts, "activity", map[string]string{"Long": function})

	run := c.start("WasmCancelFlow", decider, nil)
	c.decide(decider, func([]*apiv1.HistoryEvent) []*apiv1.Decision {
		return []*apiv1.Decision{scheduleActivity("long", "Long", acts, nil, activityOptions{heartbeat: 5 * time.Second})}
	})
	// While the module runs, Cadence has its last heartbeat, with the details
	// the module passed, as the host records the details of every runtime.
	c.eventually("a heartbeat of the module", 30*time.Second, func() error {
		resp, err := call(10*time.Second, func(ctx context.Context) (*apiv1.DescribeWorkflowExecutionResponse, error) {
			return c.workflow.DescribeWorkflowExecution(ctx, &apiv1.DescribeWorkflowExecutionRequest{Domain: testDomain, WorkflowExecution: run})
		})
		if err != nil {
			return err
		}
		for _, pending := range resp.GetPendingActivities() {
			if pending.GetActivityId() == "long" && strings.Contains(string(pending.GetHeartbeatDetails().GetData()), `"beating":"wasm"`) {
				return nil
			}
		}
		return errNotYet
	})
	// A signal gives the decider the decision task that requests the
	// cancellation, as in TestCadenceCancelsAnActivity.
	c.signal(run, "give-up", nil)
	canceled := false
	for !canceled {
		c.decide(decider, func(events []*apiv1.HistoryEvent) []*apiv1.Decision {
			switch {
			case outcomes(events)["long"].name != "":
				canceled = true
				return []*apiv1.Decision{completeWorkflow()}
			case !hasCancelRequest(events):
				return []*apiv1.Decision{cancelActivity("long")}
			}
			return nil
		})
	}
	events := c.awaitClosed(run)
	got := outcomes(events)["long"]
	if got.name != "ActivityTaskCanceled" {
		t.Fatalf("the activity ended as %s", got.name)
	}
	details := string(got.event.GetActivityTaskCanceledEventAttributes().GetDetails().GetData())
	if !strings.Contains(details, "ActivityCanceled") || !strings.Contains(details, "CS_CADENCE_CANCELED") {
		t.Fatalf("the details of the cancellation are %q", details)
	}
}
