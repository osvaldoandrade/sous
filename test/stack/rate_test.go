//go:build stack

package stack

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// functionRate sets cs_http_gateway.rate_limits.function_rps, which the
// example leaves at 0, no rate per function.
func functionRate(rps int) setup {
	return func(in *installation, config string) string {
		if !strings.Contains(config, "    function_rps: 0\n") {
			in.t.Fatal("the configuration has no function_rps: 0")
		}
		return strings.Replace(config, "    function_rps: 0\n", fmt.Sprintf("    function_rps: %d\n", rps), 1)
	}
}

// A function over its own request rate is refused on the real stack with 429
// CS_RATE_LIMITED and a Retry-After, through the gateway and through the
// :invoke route of the control plane, while another function of the same
// tenant goes on.
func TestAFunctionOverItsRateIsRefusedAloneOnTheStack(t *testing.T) {
	in := install(t, functionRate(2))
	suffix := fmt.Sprint(time.Now().UnixNano())
	hot, cold := "hot_"+suffix, "cold_"+suffix
	source := `export default async function(event, ctx){ return { statusCode: 200, body: "ok" }; }`
	in.create(hot, source)
	in.create(cold, source)

	refused := func(status int, header http.Header, body string) bool {
		if status != http.StatusTooManyRequests {
			return false
		}
		if !strings.Contains(body, "CS_RATE_LIMITED") || !strings.Contains(body, "function rate limit exceeded") || header.Get("Retry-After") == "" {
			t.Fatalf("a refusal of the function's rate: %d %s, Retry-After %q", status, body, header.Get("Retry-After"))
		}
		return true
	}
	// Two calls a second in bursts of two: of five calls in a row, at least
	// the last ones are over the rate.
	web := 0
	for range 5 {
		if status, header, body := in.web(hot, "prod", map[string]any{}, nil); refused(status, header, body) {
			web++
		} else if status != http.StatusOK {
			t.Fatalf("a call of %s: %d %s", hot, status, body)
		}
	}
	if web == 0 {
		t.Fatalf("five calls of %s in a row through the gateway were all served", hot)
	}
	in.wantAnswer(cold, "ok")

	api := 0
	for range 5 {
		status, header, body := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(hot)+":invoke",
			map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}}, nil)
		if refused(status, header, string(body)) {
			api++
		} else if status != http.StatusOK {
			t.Fatalf("an :invoke of %s: %d %s", hot, status, body)
		}
	}
	if api == 0 {
		t.Fatalf("five :invoke calls of %s in a row were all served", hot)
	}
}
