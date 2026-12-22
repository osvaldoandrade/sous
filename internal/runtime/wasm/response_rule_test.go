package wasm

import (
	"encoding/json"
	"maps"
	"net/http"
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

func sameResponse(got, want *domain.FunctionResponse) bool {
	if got == nil || want == nil {
		return got == want
	}
	return got.StatusCode == want.StatusCode && got.Body == want.Body && got.IsBase64Encoded == want.IsBase64Encoded &&
		maps.Equal(got.Headers, want.Headers)
}

// A module whose handle returns each example of the contract gets the
// response, or fails with the error type, the contract says. A module that
// answers nothing returns 0.
func TestCsWasmKeepsTheResponseRule(t *testing.T) {
	r := NewRunner(rt.NewMemoryKV(), rt.NopCodeQ{}, 0, 0, 0)
	for _, ex := range contractResponseExamples(t) {
		t.Run(ex.Name, func(t *testing.T) {
			module := buildStaticResponseModule(t, ex.Value)
			out := r.Execute(t.Context(), buildWasmBundle(t, module, defaultManifest()), invocation(2*time.Second))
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

// Bytes that are not JSON are the body as they are, for guests without a
// JSON encoder.
func TestAModuleMayAnswerText(t *testing.T) {
	r := NewRunner(rt.NewMemoryKV(), rt.NopCodeQ{}, 0, 0, 0)
	module := buildStaticResponseModule(t, []byte("hits=3"))
	out := r.Execute(t.Context(), buildWasmBundle(t, module, defaultManifest()), invocation(2*time.Second))
	want := &domain.FunctionResponse{StatusCode: http.StatusOK, Body: "hits=3"}
	if out.Status != "success" || !sameResponse(out.Result, want) {
		t.Fatalf("got %s %+v %+v, want %+v", out.Status, out.Result, out.Error, want)
	}
}
