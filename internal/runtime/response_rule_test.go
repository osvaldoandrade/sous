package runtime

import (
	"encoding/json"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// responseExample is an example of the response rule of the host contract:
// what a function answers, and the response or the error type it makes.
type responseExample struct {
	Name string `json:"name"`
	// Value is the answer as JSON; nil when the function answers nothing.
	Value    json.RawMessage          `json:"value"`
	Response *domain.FunctionResponse `json:"response"`
	Error    string                   `json:"error"`
}

// contractResponseExamples reads the examples of the response rule from
// spec/cs.host.v1.json.
func contractResponseExamples(t *testing.T) []responseExample {
	t.Helper()
	raw, err := os.ReadFile("../../spec/cs.host.v1.json")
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

// sameResponse reports whether got is the response want, where no headers
// and empty headers are the same.
func sameResponse(got, want *domain.FunctionResponse) bool {
	if got == nil || want == nil {
		return got == want
	}
	return got.StatusCode == want.StatusCode && got.Body == want.Body && got.IsBase64Encoded == want.IsBase64Encoded &&
		maps.Equal(got.Headers, want.Headers)
}

// A cs-js handler that answers each example of the contract gets the
// response, or fails with the error type, the contract says.
func TestCsJSKeepsTheResponseRule(t *testing.T) {
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	for _, ex := range contractResponseExamples(t) {
		t.Run(ex.Name, func(t *testing.T) {
			source := "export default function () { return }"
			if ex.Value != nil {
				source = "export default function () { return (" + string(ex.Value) + ") }"
			}
			out := r.Execute(t.Context(), buildBundle(t, baseManifest(), source), invocationReq("api", map[string]any{}, time.Now().Add(time.Second)))
			if ex.Error != "" {
				if out.Status != "error" || out.Error == nil || out.Error.Type != ex.Error {
					t.Fatalf("got %s %+v %+v, want the error %s", out.Status, out.Result, out.Error, ex.Error)
				}
				return
			}
			if out.Status != "success" || !sameResponse(out.Result, ex.Response) {
				t.Fatalf("got %s %+v %+v, want %+v", out.Status, out.Result, out.Error, ex.Response)
			}
		})
	}
}
