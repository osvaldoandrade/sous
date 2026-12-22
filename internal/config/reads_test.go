package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// server.invocation_reads says how the roles read what an invocation names:
// left out, the caches keep 10000 records of each kind and trust what can
// change for a second, and a read has two attempts of 300 ms.
func TestInvocationReading(t *testing.T) {
	example, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	const block = "\n  invocation_reads:\n    cache_entries: 10000\n    cache_ttl_ms: 1000\n    attempt_timeout_ms: 300\n    attempts: 2\n"
	if !strings.Contains(string(example), block) {
		t.Fatal("config.example.yaml no longer has the server.invocation_reads block this test edits")
	}
	defaults := InvocationReading{CacheEntries: 10000, CacheTTL: time.Second, Attempt: 300 * time.Millisecond, Attempts: 2}
	for name, tc := range map[string]struct {
		block   string
		want    InvocationReading
		invalid string
	}{
		"as in the example": {block: block, want: defaults},
		"left out":          {block: "\n", want: defaults},
		"set": {
			block: "\n  invocation_reads:\n    cache_entries: 500\n    cache_ttl_ms: 250\n    attempt_timeout_ms: 1000\n    attempts: 3\n",
			want:  InvocationReading{CacheEntries: 500, CacheTTL: 250 * time.Millisecond, Attempt: time.Second, Attempts: 3},
		},
		"without caches": {
			block: "\n  invocation_reads:\n    cache_entries: 0\n",
			want:  InvocationReading{CacheTTL: time.Second, Attempt: 300 * time.Millisecond, Attempts: 2},
		},
		"negative entries":      {block: "\n  invocation_reads:\n    cache_entries: -1\n", invalid: "server.invocation_reads.cache_entries"},
		"too many entries":      {block: "\n  invocation_reads:\n    cache_entries: 1000001\n", invalid: "server.invocation_reads.cache_entries"},
		"a negative TTL":        {block: "\n  invocation_reads:\n    cache_ttl_ms: -1\n", invalid: "server.invocation_reads.cache_ttl_ms"},
		"a TTL over a minute":   {block: "\n  invocation_reads:\n    cache_ttl_ms: 60001\n", invalid: "server.invocation_reads.cache_ttl_ms"},
		"a negative attempt":    {block: "\n  invocation_reads:\n    attempt_timeout_ms: -1\n", invalid: "server.invocation_reads.attempt_timeout_ms"},
		"an attempt over 30 s":  {block: "\n  invocation_reads:\n    attempt_timeout_ms: 30001\n", invalid: "server.invocation_reads.attempt_timeout_ms"},
		"negative attempts":     {block: "\n  invocation_reads:\n    attempts: -1\n", invalid: "server.invocation_reads.attempts"},
		"more than 10 attempts": {block: "\n  invocation_reads:\n    attempts: 11\n", invalid: "server.invocation_reads.attempts"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(strings.Replace(string(example), block, tc.block, 1)), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if tc.invalid != "" {
				if err == nil || !strings.Contains(err.Error(), tc.invalid) {
					t.Fatalf("Load = %v, want an error about %s", err, tc.invalid)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.InvocationReading(); got != tc.want {
				t.Fatalf("InvocationReading() = %+v, want %+v", got, tc.want)
			}
		})
	}
	if got := (Config{}).InvocationReading(); got != defaults {
		t.Fatalf("a Config built in code reads with %+v, want %+v", got, defaults)
	}
}
