package frontend

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// A start, and the start of a signal with a start, go to the frontend with
// their search attributes, each value as the JSON it is; a start without any
// sends none.
func TestAStartSendsItsSearchAttributes(t *testing.T) {
	f := &fakeWorkflows{runID: "run-1"}
	client := serveWorkflows(t, f)
	start := domain.WorkflowStart{
		Domain: "orders", WorkflowID: "order-7", WorkflowType: "OrderFlow", TaskList: "orders-tl", ExecutionStartToCloseTimeoutSeconds: 60,
		SearchAttributes: map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`), "CustomBoolField": json.RawMessage(`null`)},
	}
	if _, err := client.StartWorkflow(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	if _, err := client.SignalWithStartWorkflow(context.Background(), domain.WorkflowSignalWithStart{WorkflowStart: start, SignalName: "add"}); err != nil {
		t.Fatal(err)
	}
	start.SearchAttributes = nil
	if _, err := client.StartWorkflow(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	want := indexed(map[string]string{"CustomKeywordField": `"paid"`, "CustomIntField": `7`, "CustomBoolField": `null`})
	sent := f.sent()
	if got := sent[0].(*apiv1.StartWorkflowExecutionRequest).GetSearchAttributes(); !proto.Equal(got, want) {
		t.Errorf("the start sent the search attributes %v, want %v", got, want)
	}
	if got := sent[1].(*apiv1.SignalWithStartWorkflowExecutionRequest).GetStartRequest().GetSearchAttributes(); !proto.Equal(got, want) {
		t.Errorf("the signal with a start sent the search attributes %v, want %v", got, want)
	}
	if got := sent[2].(*apiv1.StartWorkflowExecutionRequest).GetSearchAttributes(); got != nil {
		t.Errorf("a start without search attributes sent %v", got)
	}
}

// A description has the search attributes of the run as JSON values: one
// another client wrote as text is a string. A run without any has an empty
// object of them.
func TestADescriptionHasTheSearchAttributesOfTheRun(t *testing.T) {
	described := &apiv1.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &apiv1.WorkflowExecutionInfo{
			WorkflowExecution: &apiv1.WorkflowExecution{WorkflowId: "order-7", RunId: "run-1"},
			Type:              &apiv1.WorkflowType{Name: "OrderFlow"}, StartTime: timestamppb.New(time.UnixMilli(1_798_000_000_123)),
			SearchAttributes: indexed(map[string]string{"CustomKeywordField": `"paid"`, "CustomIntField": `7`, "tags": `["a","b"]`, "note": `plain text`}),
		},
	}
	f := &fakeWorkflows{running: described}
	client := serveWorkflows(t, f)
	ref := domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7", RunID: "run-1"}
	got, err := client.DescribeWorkflow(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(got.SearchAttributes)
	if want := `{"CustomIntField":7,"CustomKeywordField":"paid","note":"plain text","tags":["a","b"]}`; string(raw) != want {
		t.Fatalf("the search attributes are %s, want %s", raw, want)
	}
	described.GetWorkflowExecutionInfo().SearchAttributes = nil
	if got, err = client.DescribeWorkflow(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	if raw, _ = json.Marshal(got); !json.Valid(raw) || got.SearchAttributes == nil || len(got.SearchAttributes) != 0 {
		t.Fatalf("a run without search attributes is described as %s", raw)
	}
}
