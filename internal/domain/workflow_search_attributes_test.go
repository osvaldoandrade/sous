package domain

import (
	"encoding/json"
	"testing"
)

// A start may name search attributes for its run: each has a name and a
// value that is JSON, null included.
func TestAStartNamesTheSearchAttributesOfItsRun(t *testing.T) {
	for name, tc := range map[string]struct {
		attributes map[string]json.RawMessage
		refuse     string
	}{
		"attributes":            {map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`), "CustomBoolField": json.RawMessage(`null`)}, ""},
		"none":                  {map[string]json.RawMessage{}, ""},
		"one without a name":    {map[string]json.RawMessage{" ": json.RawMessage(`1`)}, "a search attribute has no name"},
		"one that is not JSON":  {map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`paid`)}, "the search attribute CustomKeywordField is not JSON"},
		"one of a broken value": {map[string]json.RawMessage{"CustomIntField": json.RawMessage(`{`)}, "the search attribute CustomIntField is not JSON"},
	} {
		t.Run(name, func(t *testing.T) {
			s := validStart()
			s.SearchAttributes = tc.attributes
			err := s.Validate()
			if withSignal := (WorkflowSignalWithStart{WorkflowStart: s, SignalName: "paid"}).Validate(); (err == nil) != (withSignal == nil) {
				t.Fatalf("the start is refused with %v, and its signal with a start with %v", err, withSignal)
			}
			if tc.refuse == "" {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			if !refusedFor(err, tc.refuse) {
				t.Fatalf("err = %v, want CS_VALIDATION_FAILED saying %q", err, tc.refuse)
			}
		})
	}
}

// A start reads its search attributes under the name of the host contract,
// each value as the JSON it was written as, and a description writes those
// of a run under the same name.
func TestTheSearchAttributesHaveTheNameOfTheContract(t *testing.T) {
	var start WorkflowSignalWithStart
	raw := `{"domain":"orders","workflowId":"order-7","searchAttributes":{"CustomKeywordField":"paid","CustomIntField":7,"tags":["a","b"]},"signalName":"paid"}`
	if err := json.Unmarshal([]byte(raw), &start); err != nil {
		t.Fatal(err)
	}
	got := start.SearchAttributes
	if len(got) != 3 || string(got["CustomKeywordField"]) != `"paid"` || string(got["CustomIntField"]) != `7` || string(got["tags"]) != `["a","b"]` {
		t.Fatalf("read %s", got)
	}
	written, err := json.Marshal(start.WorkflowStart)
	if err != nil {
		t.Fatal(err)
	}
	var back WorkflowStart
	if err := json.Unmarshal(written, &back); err != nil || len(back.SearchAttributes) != 3 || string(back.SearchAttributes["CustomIntField"]) != `7` {
		t.Fatalf("written as %s, read back as %s: %v", written, back.SearchAttributes, err)
	}
	if bare, _ := json.Marshal(validStart()); json.Valid(bare) && string(bare) != `{"domain":"orders","workflowId":"order-7","workflowType":"OrderFlow","taskList":"orders-tl","executionStartToCloseTimeoutSeconds":60}` {
		t.Fatalf("a start without search attributes is written as %s", bare)
	}

	described, err := json.Marshal(WorkflowDescription{
		WorkflowID: "order-7", RunID: "run-1", Status: WorkflowOpen,
		Memo: map[string]json.RawMessage{}, SearchAttributes: map[string]json.RawMessage{"CustomIntField": json.RawMessage(`7`)},
	})
	const want = `{"workflowId":"order-7","runId":"run-1","workflowType":"","taskList":"","status":"OPEN","closeStatus":null,"startTimeMs":0,"closeTimeMs":null,"memo":{},"searchAttributes":{"CustomIntField":7}}`
	if err != nil || string(described) != want {
		t.Fatalf("a description is written as %s, %v\nwant %s", described, err, want)
	}
}
