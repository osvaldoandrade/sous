package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func validConfigForTests() Config {
	var cfg Config
	cfg.ClusterName = "cs"
	cfg.Environment = "prod"

	cfg.Plugins.AuthN.Driver = "tikti"
	cfg.Plugins.AuthN.Tikti.IssuerURL = "https://tikti.example.com"
	cfg.Plugins.AuthN.Tikti.Audience = "sous"
	cfg.Plugins.AuthN.Tikti.IntrospectionURL = "https://tikti.example.com/introspect"
	cfg.Plugins.AuthN.Tikti.CacheTTLSeconds = 60
	cfg.Plugins.AuthN.Tikti.APIKey = "tikti_key"

	cfg.Plugins.Persistence.Driver = "cefasdb"
	cfg.Plugins.Persistence.CefasDB.Addr = "cefasdb:9090"
	cfg.Plugins.Persistence.CefasDB.TokenURL = "https://tikti.example.com/v1/oauth2/token"
	cfg.Plugins.Persistence.CefasDB.Credential = "tk_db"

	cfg.Plugins.Messaging.Driver = "codeq"
	cfg.Plugins.Messaging.CodeQ.BaseURL = "http://codeq:8080"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "https://tikti.example.com/v1/oauth2/token"
	cfg.Plugins.Messaging.CodeQ.Credential = "tk_test"

	// E6.01: secrets driver defaults to the in-memory provider, which
	// matches the syncPluginConfig fallback. Validate() requires a
	// non-empty driver so test fixtures must opt into one explicitly.
	cfg.Plugins.Secrets.Driver = "memory"

	cfg.CSControl.HTTP.Addr = ":8080"
	cfg.CSHTTPGateway.HTTP.Addr = ":8081"
	cfg.CSInvokerPool.HTTP.Addr = ":8082"
	cfg.CSCadencePoller.HTTP.Addr = ":8084"
	cfg.CSControl.Limits.MaxBundleBytes = 1024
	cfg.CSControl.Limits.DraftTTLSeconds = 60
	cfg.CSControl.Limits.ActTTLSeconds = 120
	return cfg
}

func TestValidateBranches(t *testing.T) {
	tests := []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"missing cluster", func(c *Config) { c.ClusterName = "" }, "cluster_name is required"},
		{"missing environment", func(c *Config) { c.Environment = "" }, "environment is required"},
		{"unsupported authn", func(c *Config) { c.Plugins.AuthN.Driver = "x" }, "unsupported authn plugin driver"},
		{"missing tikti issuer", func(c *Config) { c.Plugins.AuthN.Tikti.IssuerURL = "" }, "plugins.authn.tikti.issuer_url is required"},
		{"missing tikti audience", func(c *Config) { c.Plugins.AuthN.Tikti.Audience = "" }, "plugins.authn.tikti.audience is required"},
		{"unsupported persistence", func(c *Config) { c.Plugins.Persistence.Driver = "x" }, "unsupported persistence plugin driver"},
		{"missing cefasdb address", func(c *Config) { c.Plugins.Persistence.CefasDB.Addr = "" }, "plugins.persistence.cefasdb.addr is required"},
		{"missing cefasdb token url", func(c *Config) { c.Plugins.Persistence.CefasDB.TokenURL = "" }, "plugins.persistence.cefasdb.token_url is required"},
		{"missing cefasdb credential", func(c *Config) { c.Plugins.Persistence.CefasDB.Credential = " " }, "plugins.persistence.cefasdb.credential or credential_file is required"},
		{"removed kvrocks driver", func(c *Config) { c.Plugins.Persistence.Driver = "kvrocks" }, "unsupported persistence plugin driver: kvrocks"},
		{"unsupported messaging", func(c *Config) { c.Plugins.Messaging.Driver = "x" }, "unsupported messaging plugin driver"},
		{"missing codeq address", func(c *Config) { c.Plugins.Messaging.CodeQ.BaseURL = "" }, "plugins.messaging.codeq.base_url is required"},
		{"missing codeq token url", func(c *Config) { c.Plugins.Messaging.CodeQ.TokenURL = "" }, "plugins.messaging.codeq.token_url is required"},
		{"missing codeq credential", func(c *Config) { c.Plugins.Messaging.CodeQ.Credential = " " }, "plugins.messaging.codeq.credential or credential_file is required"},
		{"missing cs_control addr", func(c *Config) { c.CSControl.HTTP.Addr = "" }, "cs_control.http.addr is required"},
		{"missing cs_http_gateway addr", func(c *Config) { c.CSHTTPGateway.HTTP.Addr = "" }, "cs_http_gateway.http.addr is required"},
		{"missing cs_invoker_pool addr", func(c *Config) { c.CSInvokerPool.HTTP.Addr = "" }, "cs_invoker_pool.http.addr is required"},
		{"missing cs_cadence_poller addr", func(c *Config) { c.CSCadencePoller.HTTP.Addr = "" }, "cs_cadence_poller.http.addr is required"},
		{"negative cs_control write timeout", func(c *Config) { c.CSControl.HTTP.WriteTimeoutMS = -1 }, "cs_control.http.write_timeout_ms must not be negative"},
		{"negative cs_http_gateway read timeout", func(c *Config) { c.CSHTTPGateway.HTTP.ReadTimeoutMS = -1 }, "cs_http_gateway.http.read_timeout_ms must not be negative"},
		{"negative cs_http_gateway idle timeout", func(c *Config) { c.CSHTTPGateway.HTTP.IdleTimeoutMS = -1 }, "cs_http_gateway.http.idle_timeout_ms must not be negative"},
		{"invalid max bundle", func(c *Config) { c.CSControl.Limits.MaxBundleBytes = 0 }, "max_bundle_bytes must be > 0"},
		{"invalid draft ttl", func(c *Config) { c.CSControl.Limits.DraftTTLSeconds = 0 }, "draft_ttl_seconds must be > 0"},
		{"invalid act ttl", func(c *Config) { c.CSControl.Limits.ActTTLSeconds = 0 }, "activation_ttl_seconds must be > 0"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfigForTests()
			tc.edit(&cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate error = %v, want contains %q", err, tc.want)
			}
		})
	}

	cfg := validConfigForTests()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config should pass, got %v", err)
	}
}

func TestOverrideEnvAndSyncPluginConfig(t *testing.T) {
	cfg := Config{}
	cfg.ClusterName = "orig"
	cfg.Environment = "dev"
	cfg.Tikti.IntrospectionURL = "http://tikti-old"
	cfg.Tikti.CacheTTLSeconds = 30

	t.Setenv("CS_CLUSTER_NAME", "from-env-cluster")
	t.Setenv("CS_ENVIRONMENT", "from-env-env")
	t.Setenv("CS_CEFASDB_ADDR", "127.0.0.1:9090")
	t.Setenv("CS_CEFASDB_CREDENTIAL", "tk_db_env")
	t.Setenv("CS_CODEQ_BASE_URL", "http://codeq.internal:8080")
	t.Setenv("CS_CODEQ_CREDENTIAL", "tk_env")
	t.Setenv("CS_TIKTI_INTROSPECTION_URL", "https://tikti.example.com/introspect")
	t.Setenv("CS_TIKTI_API_KEY", "tikti_api_key_env")
	t.Setenv("CS_TIKTI_CACHE_TTL_SECONDS", "90")
	overrideEnv(&cfg)

	if cfg.ClusterName != "from-env-cluster" || cfg.Environment != "from-env-env" {
		t.Fatalf("unexpected cluster/env override: %+v", cfg)
	}
	if db := cfg.Plugins.Persistence.CefasDB; db.Addr != "127.0.0.1:9090" || db.Credential != "tk_db_env" {
		t.Fatal("the CefasDB environment overrides were not applied")
	}
	if q := cfg.Plugins.Messaging.CodeQ; q.BaseURL != "http://codeq.internal:8080" || q.Credential != "tk_env" {
		t.Fatal("the codeQ environment overrides were not applied")
	}
	if cfg.Tikti.IntrospectionURL == "" || cfg.Plugins.AuthN.Tikti.IntrospectionURL == "" {
		t.Fatalf("unexpected tikti override: %+v %+v", cfg.Tikti, cfg.Plugins.AuthN.Tikti)
	}
	if cfg.Tikti.APIKey != "tikti_api_key_env" || cfg.Plugins.AuthN.Tikti.APIKey != "tikti_api_key_env" {
		t.Fatalf("unexpected tikti api key override: %+v %+v", cfg.Tikti, cfg.Plugins.AuthN.Tikti)
	}
	if cfg.Tikti.CacheTTLSeconds != 90 || cfg.Plugins.AuthN.Tikti.CacheTTLSeconds != 90 {
		t.Fatalf("unexpected tikti ttl override: %+v %+v", cfg.Tikti, cfg.Plugins.AuthN.Tikti)
	}

	// Invalid env TTL should be ignored.
	t.Setenv("CS_TIKTI_CACHE_TTL_SECONDS", "nope")
	cfg.Tikti.CacheTTLSeconds = 45
	cfg.Plugins.AuthN.Tikti.CacheTTLSeconds = 45
	overrideEnv(&cfg)
	if cfg.Tikti.CacheTTLSeconds != 45 || cfg.Plugins.AuthN.Tikti.CacheTTLSeconds != 45 {
		t.Fatalf("invalid env TTL should be ignored, got %+v %+v", cfg.Tikti, cfg.Plugins.AuthN.Tikti)
	}

	// Sync plugin config should fill defaults and hydrate legacy fields back.
	cfg = Config{}
	cfg.ClusterName = "cs"
	cfg.Environment = "prod"
	cfg.Tikti.IntrospectionURL = "https://tikti.example.com/introspect"
	cfg.Tikti.CacheTTLSeconds = 70
	cfg.Tikti.APIKey = "tikti_key_from_legacy"

	syncPluginConfig(&cfg)
	if cfg.Plugins.AuthN.Driver != "tikti" || cfg.Plugins.Persistence.Driver != "cefasdb" || cfg.Plugins.Messaging.Driver != "codeq" {
		t.Fatalf("default drivers not set: %+v", cfg.Plugins)
	}
	if cfg.Plugins.AuthN.Tikti.IntrospectionURL == "" {
		t.Fatalf("plugin hydration failed: %+v", cfg.Plugins)
	}
	if cfg.Plugins.AuthN.Tikti.APIKey != "tikti_key_from_legacy" || cfg.Tikti.APIKey != "tikti_key_from_legacy" {
		t.Fatalf("unexpected tikti api key hydration: %+v %+v", cfg.Tikti, cfg.Plugins.AuthN.Tikti)
	}
}

func TestLoadErrors(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("expected read error for missing config")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(path, []byte("{bad_yaml"), 0o600); err != nil {
		t.Fatalf("write bad yaml: %v", err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("expected yaml unmarshal error")
	}
}

// The spare processes an invoker keeps ready are bounded by spare and
// spare_min, with the defaults of what the configuration leaves out.
func TestTheBoundsOfTheSpareProcesses(t *testing.T) {
	zero, two, eight := 0, 2, 8
	for name, tc := range map[string]struct {
		spare       int
		spareMin    *int
		least, most int
	}{
		"neither set":               {0, nil, DefaultIsolationSpareMin, DefaultIsolationSpare},
		"a most below the least":    {1, nil, 1, 1},
		"none ready when idle":      {8, &zero, 0, 8},
		"both set":                  {8, &two, 2, 8},
		"as many ready as the most": {8, &eight, 8, 8},
	} {
		var p InvokerPool
		p.Isolation.Spare, p.Isolation.SpareMin = tc.spare, tc.spareMin
		if least, most := p.Spares(); least != tc.least || most != tc.most {
			t.Errorf("%s: between %d and %d, want %d and %d", name, least, most, tc.least, tc.most)
		}
	}
}

// What tells the roles of the server how to work together is checked when
// the configuration is loaded.
func TestInvokerSettingsAreChecked(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*Config)
		want   string
	}{
		"more attempts than the queue delivers":  {func(c *Config) { c.CSInvokerPool.Retry.MaxAttempts = MaxRetryAttempts + 1 }, "cs_invoker_pool.retry.max_attempts"},
		"a negative number of attempts":          {func(c *Config) { c.CSInvokerPool.Retry.MaxAttempts = -1 }, "cs_invoker_pool.retry.max_attempts"},
		"an invoker address without a scheme":    {func(c *Config) { c.CSInvokerPool.URL = "cs-invoker-pool:8082" }, "cs_invoker_pool.url"},
		"an invoker address that is not HTTP":    {func(c *Config) { c.CSInvokerPool.URL = "grpc://cs-invoker-pool:8082" }, "cs_invoker_pool.url"},
		"an isolation mode that does not exist":  {func(c *Config) { c.CSInvokerPool.Isolation.Mode = "container" }, "cs_invoker_pool.isolation.mode"},
		"more spare processes than is sane":      {func(c *Config) { c.CSInvokerPool.Isolation.Spare = MaxIsolationSpare + 1 }, "cs_invoker_pool.isolation.spare"},
		"more kept processes than is sane":       {func(c *Config) { n := MaxIsolationKeep + 1; c.CSInvokerPool.Isolation.Keep = &n }, "cs_invoker_pool.isolation.keep"},
		"a negative number of kept processes":    {func(c *Config) { n := -1; c.CSInvokerPool.Isolation.Keep = &n }, "cs_invoker_pool.isolation.keep"},
		"a python isolation that does not exist": {func(c *Config) { c.CSInvokerPool.Isolation.Python = "chroot" }, "cs_invoker_pool.isolation.python"},
		"a gateway host given as a URL":          {func(c *Config) { c.CSInvokerPool.ParentActivationHosts = []string{"https://gw.example.com"} }, "cs_invoker_pool.parent_activation_hosts"},
		"a gateway host with a port":             {func(c *Config) { c.CSInvokerPool.ParentActivationHosts = []string{"gw.example.com:443"} }, "cs_invoker_pool.parent_activation_hosts"},
		"an empty gateway host":                  {func(c *Config) { c.CSInvokerPool.ParentActivationHosts = []string{""} }, "cs_invoker_pool.parent_activation_hosts"},
		"fewer spare processes than none":        {func(c *Config) { n := -1; c.CSInvokerPool.Isolation.SpareMin = &n }, "cs_invoker_pool.isolation.spare_min"},
		"a least above the most spares":          {func(c *Config) { n := 3; c.CSInvokerPool.Isolation.Spare, c.CSInvokerPool.Isolation.SpareMin = 2, &n }, "cs_invoker_pool.isolation.spare_min"},
		"a least above the default most":         {func(c *Config) { n := DefaultIsolationSpare + 1; c.CSInvokerPool.Isolation.SpareMin = &n }, "cs_invoker_pool.isolation.spare_min"},
		"a code cache of negative size":          {func(c *Config) { c.CSInvokerPool.Cache.CodeBytesMax = -1 }, "cs_invoker_pool.cache.code_bytes_max"},
		"a python scratch of negative size":      {func(c *Config) { c.CSInvokerPool.Limits.PythonScratchMB = -1 }, "cs_invoker_pool.limits.python_scratch_mb"},
		"a python scratch larger than is sane":   {func(c *Config) { c.CSInvokerPool.Limits.PythonScratchMB = MaxPythonScratchMB + 1 }, "cs_invoker_pool.limits.python_scratch_mb"},
		"a python scratch given in bytes":        {func(c *Config) { c.CSInvokerPool.Limits.PythonScratchMB = 64 << 20 }, "cs_invoker_pool.limits.python_scratch_mb"},
	} {
		cfg := validConfigForTests()
		tc.change(&cfg)
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Validate() = %v, want an error about %s", name, err, tc.want)
		}
	}
	cfg := validConfigForTests()
	cfg.CSInvokerPool.Retry.MaxAttempts = MaxRetryAttempts
	cfg.CSInvokerPool.URL = " http://cs-invoker-pool:8082 "
	cfg.CSInvokerPool.Isolation.Spare = MaxIsolationSpare
	cfg.CSInvokerPool.Isolation.SpareMin = &cfg.CSInvokerPool.Isolation.Spare
	none := 0
	cfg.CSInvokerPool.Isolation.Keep = &none
	cfg.CSInvokerPool.ParentActivationHosts = []string{"gw.example.com", "203.0.113.7", "::1"}
	for _, scratch := range []int{0, 1, 64, MaxPythonScratchMB} {
		cfg.CSInvokerPool.Limits.PythonScratchMB = scratch
		if err := cfg.Validate(); err != nil {
			t.Fatalf("a valid invoker configuration with a python scratch of %d MB was refused: %v", scratch, err)
		}
	}
	for _, mode := range []string{"", IsolationProcess, IsolationNone} {
		cfg.CSInvokerPool.Isolation.Mode = mode
		if err := cfg.Validate(); err != nil {
			t.Fatalf("a valid invoker configuration with isolation %q was refused: %v", mode, err)
		}
	}
	for _, python := range []string{"", PythonIsolationNamespaces, PythonIsolationNone} {
		cfg.CSInvokerPool.Isolation.Python = python
		if err := cfg.Validate(); err != nil {
			t.Fatalf("a valid invoker configuration with python isolation %q was refused: %v", python, err)
		}
	}
}

// The scheduler is gone. A file written for it still loads, and what it says
// there has no effect.
func TestSettingsOfTheFormerSchedulerAreIgnored(t *testing.T) {
	cfg := validConfigForTests()
	cfg.CSScheduler.TickMS = -5
	cfg.CSScheduler.LeaderElection.Enabled = true
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
}

// The listeners of the control plane and the gateway take the timeouts a file
// sets, and their defaults for those it leaves out.
func TestServerTimeouts(t *testing.T) {
	example, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	const gateway = "\ncs_http_gateway:\n  http:\n    addr: :8081\n"
	if !strings.Contains(string(example), gateway) {
		t.Fatal("config.example.yaml no longer has the cs_http_gateway block this test edits")
	}
	for name, tc := range map[string]struct {
		block            string
		control, gateway ServerTimeouts
	}{
		"left out": {
			block:   gateway,
			control: ServerTimeouts{Read: 10 * time.Second, Write: 30 * time.Second, Idle: time.Minute},
			gateway: ServerTimeouts{Read: 15 * time.Second, Write: time.Minute, Idle: time.Minute},
		},
		"set": {
			block:   gateway + "    read_timeout_ms: 5000\n    write_timeout_ms: 960000\n    idle_timeout_ms: 0\n",
			control: ServerTimeouts{Read: 10 * time.Second, Write: 30 * time.Second, Idle: time.Minute},
			gateway: ServerTimeouts{Read: 5 * time.Second, Write: 16 * time.Minute, Idle: time.Minute},
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(strings.Replace(string(example), gateway, tc.block, 1)), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.ControlTimeouts(); got != tc.control {
				t.Errorf("control: %+v, want %+v", got, tc.control)
			}
			if got := cfg.GatewayTimeouts(); got != tc.gateway {
				t.Errorf("gateway: %+v, want %+v", got, tc.gateway)
			}
		})
	}
}

// server.shutdown_grace_ms sets how long requests in flight get when the
// process stops; left out it is 10 s, and a negative value is refused.
func TestShutdownGrace(t *testing.T) {
	example, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	const line = "\n  shutdown_grace_ms: 10000\n"
	if !strings.Contains(string(example), line) {
		t.Fatal("config.example.yaml no longer has the server.shutdown_grace_ms line this test edits")
	}
	for name, tc := range map[string]struct {
		line    string
		want    time.Duration
		invalid bool
	}{
		"left out": {line: "\n", want: DefaultShutdownGrace},
		"set":      {line: "\n  shutdown_grace_ms: 45000\n", want: 45 * time.Second},
		"negative": {line: "\n  shutdown_grace_ms: -1\n", invalid: true},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(strings.Replace(string(example), line, tc.line, 1)), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if tc.invalid {
				if err == nil {
					t.Fatal("a negative grace was accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.ShutdownGrace(); got != tc.want {
				t.Errorf("ShutdownGrace() = %v, want %v", got, tc.want)
			}
		})
	}
}
