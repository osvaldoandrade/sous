package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// largeFunctionBytes is the size of the large function of the benchmarks:
// that of a function bundled with a library or two.
const largeFunctionBytes = 220 << 10

// jsLibrary returns at least size bytes of JavaScript: helper functions,
// each with literals, a loop and a nested object, as a bundler leaves them.
// With export set, every helper is a named export of a module.
func jsLibrary(size int, export bool) string {
	var b strings.Builder
	prefix := ""
	if export {
		prefix = "export "
	}
	for i := 0; b.Len() < size; i++ {
		fmt.Fprintf(&b, `%[2]sfunction helper_%[1]d(input) {
  const table = ["alpha-%[1]d", "beta-%[1]d", "gamma-%[1]d", "delta-%[1]d"];
  let acc = %[1]d;
  for (let i = 0; i < input.length; i++) { acc = (acc * 31 + input.charCodeAt(i)) %% 1000003; }
  return { id: %[1]d, acc: acc, label: table[acc %% table.length], nested: { a: %[1]d * 2, b: "value-%[1]d", c: [%[1]d, %[1]d + 1, %[1]d + 2] } };
}
`, i, prefix)
	}
	return b.String()
}

// jsHandler is a handler that calls three helpers of the library and
// answers with what they return.
const jsHandler = `export default function handle(event, ctx) {
  const out = [helper_0(event.name), helper_1(event.name), helper_2(event.name)];
  return { statusCode: 200, headers: {}, body: JSON.stringify(out) };
}
`

// benchBundle builds the bundle of a cs-js function whose library takes
// libraryBytes. With imports, the library is a module of its own that
// function.js imports through the frozen import map; without, it is part
// of function.js.
func benchBundle(b *testing.B, libraryBytes int, imports bool) []byte {
	b.Helper()
	manifest := domain.Manifest{
		Schema: "cs.function.script.v1", Runtime: domain.RuntimeCSJS, Entry: "function.js", Handler: "default",
		Limits: domain.ManifestLimits{TimeoutMS: 30000, MemoryMB: 128, MaxConcurrency: 1},
		Capabilities: domain.ManifestCapabilities{
			KV:    domain.ManifestKVCaps{Prefixes: []string{"bench:"}, Ops: []string{"get"}},
			CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{"bench.*"}},
			HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{"example.com"}, TimeoutMS: 1000},
		},
	}
	files := map[string][]byte{}
	if imports {
		manifest.Imports = map[string]domain.ManifestImport{"lib": {Path: "lib/lib.js"}}
		files["function.js"] = []byte("import { helper_0, helper_1, helper_2 } from \"lib\"\n" + jsHandler)
		files["lib/lib.js"] = []byte(jsLibrary(libraryBytes, true))
	} else {
		files["function.js"] = []byte(jsLibrary(libraryBytes, false) + jsHandler)
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		b.Fatal(err)
	}
	files["manifest.json"] = raw
	if imports {
		resolved, err := bundle.NewResolver(bundle.ResolverOptions{}).Resolve(context.Background(), manifest, files)
		if err != nil {
			b.Fatal(err)
		}
		files = resolved.Files
	}
	out, _, _, err := bundle.BuildCanonical(files)
	if err != nil {
		b.Fatal(err)
	}
	return out
}

// BenchmarkJSRunner measures an invocation of a cs-js function on a runner
// that already ran it: a small one and one of about 220 KB, with its
// library in function.js or imported from the bundle.
func BenchmarkJSRunner(b *testing.B) {
	cases := []struct {
		name    string
		library int
		imports bool
	}{
		{"small", 1 << 10, false},
		{"small_imports", 1 << 10, true},
		{"large", largeFunctionBytes, false},
		{"large_imports", largeFunctionBytes, true},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			raw := benchBundle(b, tc.library, tc.imports)
			runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
			request := domain.InvocationRequest{
				ActivationID: "act-1", RequestID: "req-1", Tenant: "t_bench", Namespace: "default",
				Ref:        domain.Ref{Function: "bench", Version: 1},
				Trigger:    domain.Trigger{Type: "api", Source: map[string]any{}},
				DeadlineMS: time.Now().Add(time.Hour).UnixMilli(),
				Event:      map[string]any{"name": "benchmark"},
			}
			ctx := context.Background()
			if out := runner.Execute(ctx, raw, request); out.Status != "success" {
				b.Fatalf("status %s: %+v", out.Status, out.Error)
			}
			b.ReportAllocs()
			for b.Loop() {
				if out := runner.Execute(ctx, raw, request); out.Status != "success" {
					b.Fatalf("status %s: %+v", out.Status, out.Error)
				}
			}
		})
	}
}
