package python

import (
	"context"
	"encoding/json"
	"os/exec"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
)

// BenchmarkPythonRunner measures an invocation of a small cs-python
// function: the interpreter is started for each one.
func BenchmarkPythonRunner(b *testing.B) {
	if _, err := exec.LookPath("python3"); err != nil {
		b.Skipf("python3 not on PATH: %v", err)
	}
	src := `
import json, sys
req = json.load(sys.stdin)
print(json.dumps({"statusCode": 200, "headers": {}, "body": "hello " + req["event"]["name"]}))
`
	manifest, err := json.Marshal(defaultManifest())
	if err != nil {
		b.Fatal(err)
	}
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": manifest, entryFile: []byte(src)})
	if err != nil {
		b.Fatal(err)
	}
	runner := NewRunner(nil, nil, 0, 0, 0)
	request := defaultInvocation(time.Hour)
	ctx := context.Background()
	if out := runner.Execute(ctx, raw, request); out.Status != "success" {
		b.Fatalf("status %s: %+v %v", out.Status, out.Error, out.Logs)
	}
	b.ReportAllocs()
	for b.Loop() {
		if out := runner.Execute(ctx, raw, request); out.Status != "success" {
			b.Fatalf("status %s: %+v", out.Status, out.Error)
		}
	}
}
