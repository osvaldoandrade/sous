package python

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

// A result larger than the cap is cut to it, as it is stored: encoded as
// JSON. What is cut is the end of the body, and the cut is reported.
func TestTheResultOfAPythonFunctionIsCutToItsCap(t *testing.T) {
	skipIfNoPython3(t)
	const maxResult = 512
	cases := []struct {
		name  string
		char  string
		count string
	}{
		// The response fits on stdout, and takes six times as much
		// encoded: each "<" becomes <.
		{name: "escaped characters", char: "<", count: "300"},
		// The response on stdout is larger than the cap itself.
		{name: "plain text", char: "a", count: "1500"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := `
import json
print(json.dumps({"statusCode": 201, "headers": {"x-kept": "yes"}, "body": "` + tc.char + `" * ` + tc.count + `}))
`
			r := NewRunner(nil, nil, maxResult, 0, 0)
			out := r.Execute(context.Background(), buildPyBundle(t, defaultManifest(), src), defaultInvocation(2*time.Second))
			if out.Status != "success" || out.Result == nil {
				t.Fatalf("outcome = %s %+v", out.Status, out.Error)
			}
			encoded, err := json.Marshal(out.Result)
			if err != nil {
				t.Fatal(err)
			}
			if len(encoded) > maxResult {
				t.Fatalf("the result takes %d bytes encoded, more than its cap of %d", len(encoded), maxResult)
			}
			if !out.Truncated {
				t.Fatal("the result was cut and the outcome does not say so")
			}
			if out.Result.Body == "" || strings.Trim(out.Result.Body, tc.char) != "" {
				t.Fatalf("the body must be cut at its end, got %q", out.Result.Body)
			}
			if out.Result.StatusCode != http.StatusCreated || out.Result.Headers["x-kept"] != "yes" {
				t.Fatalf("the status and headers must be kept: %+v", out.Result)
			}
		})
	}
}
