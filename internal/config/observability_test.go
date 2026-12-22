package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// loadReplaced loads config.example.yaml with block in place of was, which
// it must have.
func loadReplaced(t *testing.T, was, block string) (Config, error) {
	t.Helper()
	example, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(example), was) {
		t.Fatalf("config.example.yaml no longer has the block %q this test replaces", was)
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(strings.Replace(string(example), was, block, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

// server.metrics.function_labels has the series of the invocations carry
// their functions; left out, they do not.
func TestFunctionLabelsAreAskedFor(t *testing.T) {
	for name, tc := range map[string]struct {
		block string
		want  bool
	}{
		"left out": {block: "\n"},
		"off":      {block: "\n  metrics:\n    function_labels: false\n", want: false},
		"on":       {block: "\n  metrics:\n    function_labels: true\n", want: true},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := loadReplaced(t, "\n  metrics:\n    function_labels: false\n", tc.block)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Server.Metrics.FunctionLabels != tc.want {
				t.Fatalf("function_labels = %v, want %v", cfg.Server.Metrics.FunctionLabels, tc.want)
			}
		})
	}
}
