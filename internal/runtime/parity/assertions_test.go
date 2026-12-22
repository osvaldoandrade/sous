package parity

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// TestCompareMatchesShape covers the happy path: the response carries
// the expected statusCode, body, and headers, so Compare returns no
// mismatches.
func TestCompareMatchesShape(t *testing.T) {
	exp := Expected{
		Status: "success",
		ResponseShape: map[string]any{
			"statusCode": float64(200),
			"body":       "hello",
		},
		Headers: map[string]string{"x-cs": "1"},
	}
	out := runtime.ExecutionOutput{
		Status: "success",
		Result: &domain.FunctionResponse{
			StatusCode: 200,
			Headers:    map[string]string{"x-cs": "1"},
			Body:       "hello",
		},
	}
	if miss := Compare(exp, out); len(miss) != 0 {
		t.Fatalf("unexpected mismatches: %+v", miss)
	}
}

// TestCompareFlagsDrift asserts every miss is reported, not just the
// first one. This is critical for the parity report: engineers should
// see all drifts in one CI run instead of fixing them one-by-one.
func TestCompareFlagsDrift(t *testing.T) {
	exp := Expected{
		Status: "success",
		ResponseShape: map[string]any{
			"statusCode": float64(200),
			"body":       "hello",
		},
		Headers:         map[string]string{"x-cs": "1"},
		ErrorSubstrings: []string{"won't appear"},
	}
	out := runtime.ExecutionOutput{
		Status: "error",
		Result: &domain.FunctionResponse{
			StatusCode: 500,
			Headers:    map[string]string{},
			Body:       "boom",
		},
		Error: &domain.InvocationError{Message: "other thing happened"},
	}
	miss := Compare(exp, out)
	if len(miss) < 4 {
		t.Fatalf("expected >= 4 mismatches, got %d: %+v", len(miss), miss)
	}
}

// TestCompareLogSubstrings asserts presence-only semantics: logs may
// carry extra noise but must contain every expected substring.
func TestCompareLogSubstrings(t *testing.T) {
	exp := Expected{LogSubstrings: []string{"started", "done"}}
	out := runtime.ExecutionOutput{
		Status: "success",
		Result: &domain.FunctionResponse{StatusCode: 200},
		Logs:   []string{"info: started", "info: did some work", "info: done"},
	}
	if miss := Compare(exp, out); len(miss) != 0 {
		t.Fatalf("unexpected mismatches: %+v", miss)
	}
}

// TestCompareResolvedCode locks the typed-error contract: a runtime
// that returns the right HTTP status but the wrong CSError code is
// still a parity failure. This is the guard for the "negative scenarios
// produce the same typed cserrors.Code regardless of runtime"
// acceptance criterion.
func TestCompareResolvedCode(t *testing.T) {
	exp := Expected{ResolvedCode: "CS_RUNTIME_CAPABILITY_DENIED"}
	out := runtime.ExecutionOutput{ResolvedCode: "CS_RUNTIME_EXCEPTION"}
	miss := Compare(exp, out)
	if len(miss) != 1 || miss[0].Field != "resolvedCode" {
		t.Fatalf("want one resolvedCode mismatch, got %+v", miss)
	}
}

// The body compares as JSON, the logs line by line, and the error by its
// type, its code and its word on retrying.
func TestCompareBodyLogsAndError(t *testing.T) {
	no := false
	exp := Expected{
		BodyJSON:  map[string]any{"a": float64(1), "b": []any{"x"}},
		Logs:      []string{"[info] one", "[warn] two"},
		ErrorType: "Exception", ErrorCode: "ORDER_MISSING", Retryable: &no,
	}
	matching := runtime.ExecutionOutput{
		Result: &domain.FunctionResponse{StatusCode: 200, Body: `{"b": ["x"], "a": 1}`},
		Logs:   []string{"[info] one", "[warn] two"},
		Error:  &domain.InvocationError{Type: "Exception", Code: "ORDER_MISSING", Retryable: &no},
	}
	if miss := Compare(exp, matching); len(miss) != 0 {
		t.Fatalf("unexpected mismatches: %+v", miss)
	}
	yes := true
	drifted := runtime.ExecutionOutput{
		Result: &domain.FunctionResponse{StatusCode: 200, Body: `not json`},
		Logs:   []string{"[warn] two", "[info] one"},
		Error:  &domain.InvocationError{Type: "Timeout", Code: "OTHER", Retryable: &yes},
	}
	fields := map[string]bool{}
	for _, m := range Compare(exp, drifted) {
		fields[m.Field] = true
	}
	for _, want := range []string{"bodyJson", "logs", "errorType", "errorCode", "retryable"} {
		if !fields[want] {
			t.Errorf("no mismatch of %s in %v", want, fields)
		}
	}
	if miss := Compare(Expected{Logs: []string{}}, runtime.ExecutionOutput{}); len(miss) != 0 {
		t.Errorf("no logs are an empty list: %+v", miss)
	}
}

// Two outcomes differ in the fields they do not share, whatever the order
// of the keys of a body, and never in the message of an error.
func TestOutcomeDifferences(t *testing.T) {
	a := OutcomeOf(runtime.ExecutionOutput{
		Status: "success",
		Result: &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{"content-type": "application/json"}, Body: `{"a":1,"b":2}`},
		Logs:   []string{"[info] x"},
	})
	b := OutcomeOf(runtime.ExecutionOutput{
		Status: "success",
		Result: &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{"content-type": "application/json"}, Body: `{"b": 2, "a": 1}`},
		Logs:   []string{"[info] x"},
		Error:  nil,
	})
	if d := a.Differences(b); len(d) != 0 {
		t.Fatalf("the same outcome differs in %v", d)
	}
	c := OutcomeOf(runtime.ExecutionOutput{
		Status: "error", ResolvedCode: "CS_RUNTIME_EXCEPTION",
		Error: &domain.InvocationError{Type: "Exception", Message: "one way"},
	})
	d := OutcomeOf(runtime.ExecutionOutput{
		Status: "error", ResolvedCode: "CS_RUNTIME_EXCEPTION",
		Error: &domain.InvocationError{Type: "Exception", Message: "another way"},
	})
	if diff := c.Differences(d); len(diff) != 0 {
		t.Fatalf("the message of an error counts: %v", diff)
	}
	if diff := a.Differences(c); len(diff) != 7 {
		t.Fatalf("a success and a failure differ in %v", diff)
	}
}
