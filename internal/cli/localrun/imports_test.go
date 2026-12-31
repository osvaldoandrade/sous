package localrun

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
)

// withImports is jsManifest with imports, a JSON object.
func withImports(imports string) string {
	return strings.Replace(strings.Replace(jsManifest, "%d", "2000", 1), "{", `{"imports":`+imports+",", 1)
}

// A local run resolves the imports by path, as a publish does.
func TestARunResolvesTheImportsByPath(t *testing.T) {
	f := function(t, withImports(`{"util":{"path":"lib/util.js"}}`), map[string][]byte{
		"function.js": []byte("import { greet } from \"util\";\nexport default (e) => ({ statusCode: 200, body: greet(e.name) });"),
		"lib/util.js": []byte("export function greet(name) { return \"hello \" + name; }"),
	})
	res := run(t, f, Input{Event: map[string]any{"name": "ada"}})
	if res.Invocation.Status != "success" || res.Invocation.Result.Body != "hello ada" {
		t.Fatalf("answered %+v %+v", res.Invocation, res.Invocation.Error)
	}
}

// An import that only a publish can resolve, or that no publish would take,
// fails the command before the function runs.
func TestARunRefusesTheImportsItCannotResolve(t *testing.T) {
	for name, tc := range map[string]struct{ imports, want string }{
		"by url":          {`{"zod":{"url":"https://mirror.example.com/zod.js"}}`, `imports "zod" by url`},
		"wrong integrity": {`{"util":{"path":"function.js","integrity":"sha256-AAAA"}}`, "could not resolve the imports"},
	} {
		t.Run(name, func(t *testing.T) {
			f := function(t, withImports(tc.imports), map[string][]byte{"function.js": []byte("export default () => ({ statusCode: 200 });")})
			_, err := Offline(assemble, time.Now).Run(context.Background(), f, Input{})
			var failed *failure.Error
			if !errors.As(err, &failed) || !strings.Contains(failed.Error(), tc.want) || failed.Hint == "" {
				t.Fatalf("error = %v, want one with %q and a hint", err, tc.want)
			}
		})
	}
}
