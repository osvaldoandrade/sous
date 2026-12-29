package wasm

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/cadencefake"
)

// A module names the search attributes of a start in the JSON of its
// request, as a cs-js function names them in its object: they reach Cadence
// the same from both, and the module finds those of a run in the JSON of its
// description.
func TestAModuleStartsAWorkflowWithSearchAttributesAndReadsThem(t *testing.T) {
	description := domain.WorkflowDescription{
		WorkflowID: "order-7", RunID: "run-1", WorkflowType: "OrderFlow", TaskList: "tl", Status: domain.WorkflowOpen, StartTimeMS: 7,
		Memo: map[string]json.RawMessage{}, SearchAttributes: map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`)},
	}
	fromWasm := &cadencefake.Workflows{Run: domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"}, Description: description}
	fromJS := &cadencefake.Workflows{}
	g := newGuest()
	run, withStart, described := g.buffer(8), g.buffer(8), g.buffer(8)
	g.call("cs_cadence_start_workflow", append(g.text(`{"domain":"orders","workflowId":"order-7","workflowType":"OrderFlow","taskList":"tl","executionStartToCloseTimeoutSeconds":60,"searchAttributes":{"tags":[ "b", "a" ],"CustomKeywordField":"paid","CustomIntField":7}}`), at(run))...)
	g.call("cs_cadence_signal_with_start_workflow", append(g.text(`{"domain":"orders","workflowId":"cart-1","workflowType":"CartFlow","taskList":"tl","executionStartToCloseTimeoutSeconds":60,"signalName":"add","searchAttributes":{"CustomBoolField":true}}`), at(withStart))...)
	g.call("cs_cadence_describe_workflow", append(g.text(`{"domain":"orders","workflowId":"order-7"}`), at(described))...)
	out, mem := g.run(t.Context(), t, workflowsRunner(fromWasm), workflowsManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	for n := range 3 {
		if got := mem.returned(n); got != int64(StatusOK) {
			t.Errorf("call %d returned %d, want %d", n, got, StatusOK)
		}
	}
	const want = `{"workflowId":"order-7","runId":"run-1","workflowType":"OrderFlow","taskList":"tl","status":"OPEN","closeStatus":null,"startTimeMs":7,"closeTimeMs":null,"memo":{},"searchAttributes":{"CustomIntField":7,"CustomKeywordField":"paid"}}`
	if got, _ := mem.buf(t, described); got != want {
		t.Errorf("the description answered %s\nwant %s", got, want)
	}

	manifest := workflowsManifest()
	manifest.Runtime, manifest.Entry = domain.RuntimeCSJS, "function.js"
	js := rt.New(rt.Wiring{Workflows: fromJS}, nil).Execute(t.Context(), buildJS(t, manifest, `export default function () {
  cs.cadence.startWorkflow({ domain: "orders", workflowId: "order-7", workflowType: "OrderFlow", taskList: "tl", executionStartToCloseTimeoutSeconds: 60,
    searchAttributes: { CustomIntField: 7, CustomKeywordField: "paid", tags: ["b", "a"] } })
  cs.cadence.signalWithStartWorkflow({ domain: "orders", workflowId: "cart-1", workflowType: "CartFlow", taskList: "tl", executionStartToCloseTimeoutSeconds: 60,
    signalName: "add", searchAttributes: { CustomBoolField: true } })
}`), invocation(5*time.Second))
	if js.Status != "success" {
		t.Fatalf("cs-js: %s %+v", js.Status, js.Error)
	}
	wasmCalls, jsCalls := fromWasm.Calls(), fromJS.Calls()
	if len(wasmCalls) != 3 || len(jsCalls) != 2 {
		t.Fatalf("cs-wasm made %d calls and cs-js %d", len(wasmCalls), len(jsCalls))
	}
	started := map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`), "tags": json.RawMessage(`["b","a"]`)}
	if got := wasmCalls[0].Request.(domain.WorkflowStart).SearchAttributes; !reflect.DeepEqual(got, started) {
		t.Errorf("the start of the module reached Cadence with the search attributes %s, want %s", got, started)
	}
	for i := range jsCalls {
		if a, b := wasmCalls[i].Request, jsCalls[i].Request; !reflect.DeepEqual(a, b) {
			t.Errorf("call %d: cs-wasm sent %#v, cs-js %#v", i, a, b)
		}
	}
}

// A start whose search attributes the host cannot take, and one whose search
// attributes Cadence refuses, for a name the cluster does not have, return
// CS_ERR_INVALID_ARG, the status of CS_VALIDATION_FAILED, which cs_last_error
// answers with what was wrong.
func TestAStartOfAModuleWithSearchAttributesThatAreRefusedSaysWhy(t *testing.T) {
	const start = `{"domain":"orders","workflowId":"w","workflowType":"T","taskList":"t","executionStartToCloseTimeoutSeconds":1,"searchAttributes":`
	for name, tc := range map[string]struct {
		workflows  *cadencefake.Workflows
		attributes string
		status     int32
		message    string
	}{
		"an attribute without a name":   {&cadencefake.Workflows{}, `{"":1}}`, StatusErrInvalidArg, "cs.cadence.startWorkflow: a search attribute has no name"},
		"attributes that are no object": {&cadencefake.Workflows{}, `[1]}`, StatusErrInvalidArg, "not a JSON object of the members of the call"},
		"a name Cadence does not have": {
			&cadencefake.Workflows{Err: cserrors.New(cserrors.CSValidationFailed, "NoSuchField is not a valid search attribute key")},
			`{"NoSuchField":1}}`, StatusErrInvalidArg, "NoSuchField is not a valid search attribute key",
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGuest()
			g.call("cs_cadence_start_workflow", append(g.text(start+tc.attributes), at(g.buffer(8)))...)
			last := g.buffer(8)
			g.call("cs_last_error", at(last))
			out, mem := g.run(t.Context(), t, workflowsRunner(tc.workflows), workflowsManifest())
			if mem == nil {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
			if got := mem.returned(0); got != int64(tc.status) {
				t.Errorf("the call returned %d, want %d", got, tc.status)
			}
			failure := mem.lastError(t, last)
			if failure.Code != string(cserrors.CSValidationFailed) || failure.Retryable == nil || *failure.Retryable || !strings.Contains(failure.Message, tc.message) {
				t.Errorf("cs_last_error answered %+v (retryable %v), want CS_VALIDATION_FAILED saying %q", failure, deref(failure.Retryable), tc.message)
			}
		})
	}
}
