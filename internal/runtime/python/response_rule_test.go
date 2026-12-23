package python

import (
	"encoding/hex"
	"encoding/json"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// responseExample is an example of the response rule of the host contract.
type responseExample struct {
	Name string `json:"name"`
	// Value is the answer as JSON; nil when the function answers nothing.
	Value    json.RawMessage          `json:"value"`
	Response *domain.FunctionResponse `json:"response"`
	Error    string                   `json:"error"`
}

func contractResponseExamples(t *testing.T) []responseExample {
	t.Helper()
	raw, err := os.ReadFile("../../../spec/cs.host.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Response struct {
			Examples []responseExample `json:"examples"`
		} `json:"response"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	if len(contract.Response.Examples) == 0 {
		t.Fatal("the contract has no examples of the response rule")
	}
	return contract.Response.Examples
}

// A cs-python handler that returns each example of the contract gets the
// response, or fails with the error type, the contract says, whether its
// interpreter is kept or not.
func TestCsPythonKeepsTheResponseRule(t *testing.T) {
	skipIfNoPython3(t)
	r := NewRunner(rt.NewMemoryKV(), rt.NopCodeQ{}, 0, 0, 0)
	for _, ex := range contractResponseExamples(t) {
		t.Run(ex.Name, func(t *testing.T) {
			source := "def handler(event, ctx):\n    pass\n"
			if ex.Value != nil {
				// The value is the JSON of the contract, decoded.
				source = "import json\ndef handler(event, ctx):\n    return json.loads(bytes.fromhex('" + hex.EncodeToString(ex.Value) + "'))\n"
			}
			bundle := buildPyBundle(t, defaultManifest(), source)
			// A runner that keeps its interpreter answers each invocation by
			// the same rule, the second in the interpreter of the first.
			outs := append([]rt.ExecutionOutput{r.Execute(t.Context(), bundle, defaultInvocation(3*time.Second))},
				keptOutcomes(t, t.Context(), keptRunner(t, newDoubles(t), 0), bundle, 3*time.Second)...)
			for _, out := range outs {
				if ex.Error != "" {
					if out.Status != "error" || out.Error == nil || out.Error.Type != ex.Error {
						t.Fatalf("got %s %+v %+v, want the error %s", out.Status, out.Result, out.Error, ex.Error)
					}
					continue
				}
				got, want := out.Result, ex.Response
				if out.Status != "success" || got == nil || got.StatusCode != want.StatusCode || got.Body != want.Body ||
					got.IsBase64Encoded != want.IsBase64Encoded || !maps.Equal(got.Headers, want.Headers) {
					t.Fatalf("got %s %+v %+v, want %+v", out.Status, got, out.Error, want)
				}
			}
		})
	}
}
