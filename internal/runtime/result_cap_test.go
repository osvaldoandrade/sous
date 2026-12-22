package runtime

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// A result larger than the cap is cut to it, as it is stored: encoded as
// JSON. What is cut is the end of the body, and the cut is reported.
func TestTheResultOfAFunctionIsCutToItsCap(t *testing.T) {
	const maxResult = 1024
	cases := []struct {
		name string
		// body is a JS expression for the body the function returns.
		body   string
		base64 bool
	}{
		{name: "plain text", body: `"a".repeat(5000)`},
		// Each "<" takes six bytes once encoded: <.
		{name: "escaped characters", body: `"<".repeat(5000)`},
		// The body is never cut inside a character.
		{name: "multibyte characters", body: `"€".repeat(5000)`},
		// A base64 body is cut to whole groups of four, so it still decodes.
		{name: "base64", body: `"QUJD".repeat(2000)`, base64: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			js := `export default function() {
  return { statusCode: 201, headers: {"x-kept": "yes"}, body: ` + tc.body + `, isBase64Encoded: ` + map[bool]string{true: "true", false: "false"}[tc.base64] + ` }
}`
			r := NewRunner(NewMemoryKV(), NopCodeQ{}, maxResult, 0, 0)
			out := r.Execute(t.Context(), buildBundle(t, baseManifest(), js), invocationReq("api", map[string]any{}, time.Now().Add(time.Second)))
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
			assertCutBody(t, out.Result.Body, tc.base64)
			if out.Result.StatusCode != http.StatusCreated || out.Result.Headers["x-kept"] != "yes" {
				t.Fatalf("the status and headers must be kept: %+v", out.Result)
			}
		})
	}
}

// A result within the cap is kept whole and not reported as cut.
func TestAResultWithinItsCapIsKeptWhole(t *testing.T) {
	js := `export default function() { return { statusCode: 200, body: "<".repeat(100) } }`
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 1024, 0, 0)
	out := r.Execute(t.Context(), buildBundle(t, baseManifest(), js), invocationReq("api", map[string]any{}, time.Now().Add(time.Second)))
	if out.Status != "success" || out.Result == nil || out.Result.Body != strings.Repeat("<", 100) || out.Truncated {
		t.Fatalf("outcome = %s truncated=%v result=%+v", out.Status, out.Truncated, out.Result)
	}
}

// assertCutBody checks that body is a non-empty cut of a body made of one
// repeated piece, ends on a whole piece, and still decodes when it is base64.
func assertCutBody(t *testing.T, body string, isBase64 bool) {
	t.Helper()
	if body == "" {
		t.Fatal("the body was dropped instead of cut")
	}
	if !utf8.ValidString(body) {
		t.Fatalf("the body was cut inside a character: %q", body[len(body)-4:])
	}
	if isBase64 {
		if _, err := base64.StdEncoding.DecodeString(body); err != nil {
			t.Fatalf("the cut base64 body does not decode: %v", err)
		}
	}
}

func TestCapResult(t *testing.T) {
	big := strings.Repeat("x", 300)
	// The encoding of a response with an empty body; each character of
	// the body adds to it.
	empty := len(`{"statusCode":200,"body":""}`)
	cases := []struct {
		name     string
		res      *domain.FunctionResponse
		max      int
		wantCut  bool
		wantBody string
		wantHdrs bool
	}{
		{name: "nil", res: nil, max: 10},
		{name: "fits", res: &domain.FunctionResponse{StatusCode: 200, Body: "ok"}, max: 100, wantBody: "ok"},
		{name: "no cap", res: &domain.FunctionResponse{StatusCode: 200, Body: big}, max: 0, wantBody: big},
		{name: "exactly at the cap", res: &domain.FunctionResponse{StatusCode: 200, Body: big}, max: empty + 10, wantCut: true, wantBody: strings.Repeat("x", 10)},
		{name: "an escaped character is not split", res: &domain.FunctionResponse{StatusCode: 200, Body: `"""`}, max: empty + 3, wantCut: true, wantBody: `"`},
		{name: "invalid UTF-8", res: &domain.FunctionResponse{StatusCode: 200, Body: "\xff\xff\xff\xff"}, max: empty + 12, wantCut: true, wantBody: "\xff\xff"},
		{name: "base64 keeps groups of four", res: &domain.FunctionResponse{StatusCode: 200, Body: "QUJDREVG", IsBase64Encoded: true}, max: len(`{"statusCode":200,"body":"","isBase64Encoded":true}`) + 6, wantCut: true, wantBody: "QUJD"},
		{name: "headers alone too large", res: &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{"x": big}, Body: "ok"}, max: 100, wantCut: true},
		{name: "headers kept", res: &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{"x": "y"}, Body: big}, max: 100, wantCut: true, wantHdrs: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, cut := CapResult(tc.res, tc.max)
			if cut != tc.wantCut {
				t.Fatalf("cut = %v, want %v", cut, tc.wantCut)
			}
			if tc.res == nil {
				if got != nil {
					t.Fatalf("got %+v for nil", got)
				}
				return
			}
			if tc.wantBody != "" || !tc.wantCut {
				if got.Body != tc.wantBody {
					t.Fatalf("body = %q, want %q", got.Body, tc.wantBody)
				}
			}
			if tc.max > 0 {
				if raw, _ := json.Marshal(got); len(raw) > tc.max {
					t.Fatalf("%s takes %d bytes, more than %d", raw, len(raw), tc.max)
				}
			}
			if tc.wantHdrs && got.Headers["x"] != "y" {
				t.Fatalf("headers lost: %+v", got)
			}
			if got.StatusCode != tc.res.StatusCode {
				t.Fatalf("status lost: %+v", got)
			}
		})
	}
}
