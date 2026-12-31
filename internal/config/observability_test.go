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
			cfg, err := loadReplaced(t, "\n  metrics:\n    # addr: \":9090\"\n    function_labels: false\n", tc.block)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Server.Metrics.FunctionLabels != tc.want {
				t.Fatalf("function_labels = %v, want %v", cfg.Server.Metrics.FunctionLabels, tc.want)
			}
		})
	}
}

// server.metrics.addr gives /metrics a listener of its own.
func TestTheMetricsMayHaveTheirOwnListener(t *testing.T) {
	const was = "\n    function_labels: false\n"
	for name, tc := range map[string]struct {
		addr, want string
		invalid    bool
	}{
		"left out":      {addr: ""},
		"a port":        {addr: ":9090", want: ":9090"},
		"a host":        {addr: "127.0.0.1:9090", want: "127.0.0.1:9090"},
		"no port":       {addr: "127.0.0.1", invalid: true},
		"an empty port": {addr: "127.0.0.1:", invalid: true},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := loadReplaced(t, was, was+"    addr: \""+tc.addr+"\"\n")
			if tc.invalid {
				if err == nil || !strings.Contains(err.Error(), "server.metrics.addr") {
					t.Fatalf("error = %v, want one that names server.metrics.addr", err)
				}
				return
			}
			if err != nil || cfg.MetricsAddr() != tc.want {
				t.Fatalf("addr = %q, %v, want %q", cfg.MetricsAddr(), err, tc.want)
			}
		})
	}
}

// server.tracing traces nothing without an endpoint; with one, it samples
// every trace that begins in the process unless sample_ratio says less.
func TestTracingIsOffUnlessAnEndpointIsNamed(t *testing.T) {
	half := 0.5
	for name, tc := range map[string]struct {
		block   string
		want    TracingSettings
		invalid string
	}{
		"left out": {block: "\n"},
		"an endpoint": {
			block: "\n  tracing:\n    endpoint: otel-collector:4317\n",
			want:  TracingSettings{Endpoint: "otel-collector:4317", SampleRatio: 1},
		},
		"plaintext, half of the traces": {
			block: "\n  tracing:\n    endpoint: localhost:4317\n    insecure: true\n    sample_ratio: 0.5\n",
			want:  TracingSettings{Endpoint: "localhost:4317", Insecure: true, SampleRatio: half},
		},
		"none of the traces that begin here": {
			block: "\n  tracing:\n    endpoint: localhost:4317\n    sample_ratio: 0\n",
			want:  TracingSettings{Endpoint: "localhost:4317"},
		},
		"tenant topics": {
			block: "\n  tracing:\n    endpoint: localhost:4317\n    tenant_topics: true\n",
			want:  TracingSettings{Endpoint: "localhost:4317", SampleRatio: 1, TenantTopics: true},
		},
		"tenant topics turned off": {
			block: "\n  tracing:\n    endpoint: localhost:4317\n    tenant_topics: false\n",
			want:  TracingSettings{Endpoint: "localhost:4317", SampleRatio: 1},
		},
		"tenant topics without an endpoint": {block: "\n  tracing:\n    endpoint: \"\"\n    tenant_topics: true\n"},
		"a ratio over 1":                    {block: "\n  tracing:\n    endpoint: localhost:4317\n    sample_ratio: 1.5\n", invalid: "server.tracing.sample_ratio"},
		"a negative ratio":                  {block: "\n  tracing:\n    endpoint: localhost:4317\n    sample_ratio: -0.1\n", invalid: "server.tracing.sample_ratio"},
		"an endpoint with a scheme":         {block: "\n  tracing:\n    endpoint: http://localhost:4317\n", invalid: "server.tracing.endpoint"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := loadReplaced(t, "\n  tracing:\n    endpoint: \"\"\n", tc.block)
			if tc.invalid != "" {
				if err == nil || !strings.Contains(err.Error(), tc.invalid) {
					t.Fatalf("Load = %v, want an error about %s", err, tc.invalid)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.Tracing(); got != tc.want {
				t.Fatalf("Tracing() = %+v, want %+v", got, tc.want)
			}
		})
	}
}
