//go:build stack

package stack

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// The processes keep what invocations read in memory, and a change made
// through a process applies to its next invocation all the same: an alias
// moved by a publish or by a PUT, and a delete. With the invoker in a process
// of its own, the roles that take calls refuse a deleted function at once as
// well, though the invoker may trust it for a moment longer.
func TestChangesApplyAtOnceInTheProcessThatMadeThem(t *testing.T) {
	for name, setups := range map[string][]setup{"in one process": nil, "with the invoker apart": {apart}} {
		t.Run(name, func(t *testing.T) {
			in := install(t, setups...)
			fn := fmt.Sprintf("cache_%d", time.Now().UnixNano())
			answering := func(body string) string {
				return `export default async function(){ return { statusCode: 200, body: "` + body + `" }; }`
			}
			in.create(fn, answering("v1"))
			in.wantAnswer(fn, "v1")
			in.wantAnswer(fn, "v1")
			in.publish(fn, answering("v2"), "prod")
			in.wantAnswer(fn, "v2")
			in.api(http.StatusOK, http.MethodPut, in.functionPath(fn)+"/aliases/prod", map[string]any{"version": 1}, nil)
			in.wantAnswer(fn, "v1")

			in.api(http.StatusNoContent, http.MethodDelete, in.functionPath(fn), nil, nil)
			if status, _, body := in.web(fn, "prod", map[string]any{}, nil); status != http.StatusNotFound || !strings.Contains(body, "CS_NOT_FOUND") {
				t.Fatalf("a call right after the delete: %d %s", status, body)
			}
			if status, _, body := in.request(http.MethodPost, in.control+"/v1/tenants/"+in.tenant+in.functionPath(fn)+":invoke",
				map[string]any{"ref": map[string]any{"alias": "prod"}, "mode": "async", "event": map[string]any{}}, nil); status != http.StatusNotFound {
				t.Fatalf("queuing right after the delete: %d %s", status, body)
			}
		})
	}
}
