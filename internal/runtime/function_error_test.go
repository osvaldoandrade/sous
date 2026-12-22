package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A failure the function chose fails the invocation as an Exception that
// keeps its code and its word on retrying, also when it reaches the runtime
// wrapped, as an error a function threw does, and on its way back from the
// process that ran the function.
func TestAFailureTheFunctionChoseKeepsItsCode(t *testing.T) {
	no := false
	chosen := &FunctionError{Code: "CARD_DECLINED", Message: "the card was declined", Retryable: &no}
	for name, err := range map[string]error{
		"as it is": chosen,
		"wrapped":  &jsError{message: "Error: the card was declined", cause: fmt.Errorf("thrown: %w", chosen)},
	} {
		t.Run(name, func(t *testing.T) {
			var out ExecutionOutput
			failure := Classify(context.Background(), err)
			out.SetFailure(failure, failure.Error(), 1024)
			raw, jsonErr := json.Marshal(out)
			if jsonErr != nil {
				t.Fatal(jsonErr)
			}
			var back ExecutionOutput
			if jsonErr := json.Unmarshal(raw, &back); jsonErr != nil {
				t.Fatal(jsonErr)
			}
			e := back.Error
			if back.Status != "error" || back.ResolvedCode != cserrors.CSRuntimeException || e == nil || e.Type != ErrorTypeException ||
				e.Code != "CARD_DECLINED" || e.Retryable == nil || *e.Retryable {
				t.Fatalf("got %+v %+v", back, e)
			}
		})
	}
}

// Without a word on retrying the outcome has none, and a code a function
// may not choose is left out.
func TestAFailureKeepsOnlyWhatTheFunctionMaySay(t *testing.T) {
	var out ExecutionOutput
	failure := Classify(context.Background(), &FunctionError{Code: "CS_RUNTIME_TIMEOUT", Message: "not mine to say"})
	out.SetFailure(failure, failure.Error(), 1024)
	if out.Error.Code != "" || out.Error.Retryable != nil || out.Error.Type != ErrorTypeException || out.Status != "error" {
		t.Fatalf("got %+v", out.Error)
	}
}

func TestNewFunctionErrorChecksTheCode(t *testing.T) {
	yes := true
	err := NewFunctionError("UPSTREAM_DOWN", "the upstream is down", &yes)
	var chosen *FunctionError
	if !errors.As(err, &chosen) || chosen.Code != "UPSTREAM_DOWN" || chosen.Message != "the upstream is down" || !*chosen.Retryable {
		t.Fatalf("got %v", err)
	}
	var invalid *cserrors.CSError
	for _, code := range []string{"", "cs_mine", "has space", "1st"} {
		if err := NewFunctionError(code, "x", nil); !errors.As(err, &invalid) || invalid.Code != cserrors.CSValidationFailed {
			t.Errorf("%q: got %v", code, err)
		}
	}
}
