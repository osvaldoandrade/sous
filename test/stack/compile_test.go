//go:build stack

package stack

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// largeSource is a cs-js function of at least size bytes: helpers as a
// bundler leaves them, and a handler that calls three of them.
func largeSource(size int) string {
	var b strings.Builder
	for i := 0; b.Len() < size; i++ {
		fmt.Fprintf(&b, `function helper_%[1]d(input) {
  const table = ["alpha-%[1]d", "beta-%[1]d", "gamma-%[1]d", "delta-%[1]d"];
  let acc = %[1]d;
  for (let i = 0; i < input.length; i++) { acc = (acc * 31 + input.charCodeAt(i)) %% 1000003; }
  return { id: %[1]d, acc: acc, label: table[acc %% table.length] };
}
`, i)
	}
	b.WriteString(`export default async function(event, ctx) {
  return { statusCode: 200, body: String(helper_0("a").id + helper_1("b").id + helper_2("c").id) };
}
`)
	return b.String()
}

// A function of about 220 KB is compiled once by the process that runs it.
// The invocations that follow run what it compiled, in the kept process or
// in the invoker, and each takes a fraction of the first, which compiled it.
func TestALargeFunctionIsCompiledOnce(t *testing.T) {
	for _, tc := range []struct {
		name   string
		setups []setup
	}{{"in a process of its own", nil}, {"inside the invoker", []setup{inPlace}}} {
		t.Run(tc.name, func(t *testing.T) {
			in := install(t, tc.setups...)
			name := fmt.Sprint("large_", time.Now().UnixNano())
			in.create(name, largeSource(220<<10))
			var durations []int64
			for range 7 {
				var called struct {
					Status     string `json:"status"`
					DurationMS int64  `json:"duration_ms"`
					Result     struct {
						Body string `json:"body"`
					} `json:"result"`
				}
				in.api(http.StatusOK, http.MethodPost, in.functionPath(name)+":invoke", map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{}}, &called)
				if called.Status != "success" || called.Result.Body != "3" {
					t.Fatalf("the large function answered %+v", called)
				}
				durations = append(durations, called.DurationMS)
			}
			later := slices.Clone(durations[1:])
			slices.Sort(later)
			if first, median := durations[0], later[len(later)/2]; first < 5 || median*3 > first {
				t.Fatalf("the runs took %v ms: the first, which compiles, %d ms, and the later ones %d ms in the median", durations, first, median)
			}
		})
	}
}
