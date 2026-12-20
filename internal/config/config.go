package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	goruntime "runtime"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/osvaldoandrade/sous/internal/tikti"
)

type Config struct {
	ClusterName string `yaml:"cluster_name"`
	Environment string `yaml:"environment"`

	// Server holds what every role of the process shares.
	Server struct {
		// ShutdownGraceMS is how long requests in flight get to finish when
		// the process is told to stop. Zero, or left out, is 10 s.
		ShutdownGraceMS int `yaml:"shutdown_grace_ms"`
	} `yaml:"server"`

	// Legacy fields kept for backward compatibility.
	Tikti struct {
		IntrospectionURL string `yaml:"introspection_url"`
		CacheTTLSeconds  int    `yaml:"cache_ttl_seconds"`
		APIKey           string `yaml:"api_key"`
	} `yaml:"tikti"`

	Plugins struct {
		AuthN struct {
			Driver string `yaml:"driver"`
			Tikti  struct {
				// IssuerURL is the base URL of the Tikti installation; it
				// must equal the `iss` claim of the access tokens.
				IssuerURL string `yaml:"issuer_url"`
				// Audience is the Tikti client that access tokens for this
				// Sous installation are issued to (the `aud` claim).
				Audience string `yaml:"audience"`
				// JWKSURL overrides where the signing keys are fetched;
				// it defaults to <issuer_url>/v1/.well-known/jwks.json.
				JWKSURL string `yaml:"jwks_url"`
				// JWKSCacheSeconds is how long the key set is cached.
				JWKSCacheSeconds int `yaml:"jwks_cache_seconds"`
				// Deprecated: token introspection is no longer used. The
				// fields are still parsed so older files load.
				IntrospectionURL string `yaml:"introspection_url"`
				CacheTTLSeconds  int    `yaml:"cache_ttl_seconds"`
				APIKey           string `yaml:"api_key"`
			} `yaml:"tikti"`
		} `yaml:"authn"`
		Persistence struct {
			Driver  string `yaml:"driver"`
			CefasDB struct {
				// Addr is the host and port of CefasDB's gRPC listener.
				Addr string `yaml:"addr"`
				// TokenURL is Tikti's OAuth 2.0 token endpoint. It defaults
				// to <plugins.authn.tikti.issuer_url>/v1/oauth2/token.
				TokenURL string `yaml:"token_url"`
				// Credential is a Tikti API key of the tenant reserved for
				// this installation, with the scopes of its tables in
				// CefasDB. CredentialFile reads it from a file instead.
				Credential     string `yaml:"credential"`
				CredentialFile string `yaml:"credential_file"`
				// TablePrefix starts the names of the tables, so that
				// several installations can share one CefasDB.
				TablePrefix string `yaml:"table_prefix"`
				// TimeoutMS bounds one attempt of a call.
				TimeoutMS int `yaml:"timeout_ms"`
				TLS       struct {
					Enabled bool `yaml:"enabled"`
					// CAFile replaces the system's certificate authorities.
					CAFile string `yaml:"ca_file"`
				} `yaml:"tls"`
			} `yaml:"cefasdb"`
		} `yaml:"persistence"`
		Messaging struct {
			Driver string `yaml:"driver"`
			CodeQ  struct {
				BaseURL string `yaml:"base_url"`
				// TokenURL is Tikti's OAuth 2.0 token endpoint, where API
				// keys are exchanged for the access tokens codeQ accepts.
				// It defaults to <plugins.authn.tikti.issuer_url>/v1/oauth2/token.
				TokenURL string `yaml:"token_url"`
				// Credential is a Tikti API key of the tenant reserved for
				// this installation's own queues. CredentialFile reads it
				// from a file instead.
				Credential     string `yaml:"credential"`
				CredentialFile string `yaml:"credential_file"`
				Topics         struct {
					Invoke    string `yaml:"invoke"`
					DLQInvoke string `yaml:"dlq_invoke"`
					// Schedule is where codeQ puts the ticks of schedules.
					Schedule string `yaml:"schedule"`
				} `yaml:"topics"`
			} `yaml:"codeq"`
		} `yaml:"messaging"`
		Audit struct {
			// Sink selects the audit driver: "stdout" (default),
			// "codeq", or "webhook". See wiki/Operators-Observability.md
			// "Audit" and wiki/Operators-Configuration-Reference.md "plugins.audit".
			Sink         string `yaml:"sink"`
			TopicPrefix  string `yaml:"topic_prefix"`
			WebhookURL   string `yaml:"webhook_url"`
			HMACSecret   string `yaml:"hmac_secret"`
			HistoryLimit int    `yaml:"history_limit"`
		} `yaml:"audit"`
		// Secrets configures the external secret-provider plugin used by
		// cs-invoker-pool to resolve VersionConfig.Secrets at activation
		// start (E6.01).
		Secrets struct {
			Driver string `yaml:"driver"`
			Memory struct {
				Seed map[string]string `yaml:"seed"`
			} `yaml:"memory"`
			Vault struct {
				Addr      string `yaml:"addr"`
				Token     string `yaml:"token"`
				TokenEnv  string `yaml:"token_env"`
				KVMount   string `yaml:"kv_mount"`
				Namespace string `yaml:"namespace"`
				TimeoutMS int    `yaml:"timeout_ms"`
			} `yaml:"vault"`
		} `yaml:"secrets"`
		// Signing toggles publish-time signature enforcement for E5.02.
		Signing struct {
			Required bool `yaml:"required"`
		} `yaml:"signing"`
	} `yaml:"plugins"`

	CSControl struct {
		HTTP   HTTPServer `yaml:"http"`
		Limits struct {
			MaxBundleBytes  int `yaml:"max_bundle_bytes"`
			DraftTTLSeconds int `yaml:"draft_ttl_seconds"`
			ActTTLSeconds   int `yaml:"activation_ttl_seconds"`
		} `yaml:"limits"`
		// Subscriptions configures the in-process codeQ subscription
		// consumer launched by cs-control for E4.02 subscription triggers.
		// See wiki/Event-Sources-codeQ-Topics.md ("Subscription triggers").
		Subscriptions struct {
			// WorkerPoolDefault is the default pool size for unordered
			// bindings when the caller omits max_concurrency. Defaults to
			// 4 when zero or missing.
			WorkerPoolDefault int `yaml:"worker_pool_default"`
			// RefreshSeconds is the interval cs-control re-reads the set of
			// enabled bindings from persistence and reconciles its in-memory
			// consumer map. Defaults to 10 seconds when zero.
			RefreshSeconds int `yaml:"refresh_seconds"`
		} `yaml:"subscriptions"`
		// Publish controls the publish-time resolver (E5.01). The
		// curated-mirror allowlist is empty by default so no remote
		// fetching happens unless an operator opts in.
		Publish struct {
			Imports struct {
				AllowedMirrors    []string `yaml:"allowed_mirrors"`
				MaxBytesPerImport int      `yaml:"max_bytes_per_import"`
				TimeoutMS         int      `yaml:"timeout_ms"`
			} `yaml:"imports"`
		} `yaml:"publish"`
	} `yaml:"cs_control"`

	CSHTTPGateway struct {
		HTTP   HTTPServer `yaml:"http"`
		Limits struct {
			MaxBodyBytes   int `yaml:"max_body_bytes"`
			MaxHeaderBytes int `yaml:"max_header_bytes"`
			MaxQueryBytes  int `yaml:"max_query_bytes"`
		} `yaml:"limits"`
		RateLimits struct {
			TenantRPS   int `yaml:"tenant_rps"`
			FunctionRPS int `yaml:"function_rps"`
		} `yaml:"rate_limits"`
	} `yaml:"cs_http_gateway"`

	CSInvokerPool struct {
		HTTP struct {
			Addr string `yaml:"addr"`
		} `yaml:"http"`
		// URL is where the processes without the invoker role reach the
		// ones that have it: http://host:port of their http.addr, or of what
		// balances several of them.
		URL string `yaml:"url"`
		// ParentActivationHosts are the host names under which functions reach
		// this installation's HTTP gateway. A cs.http.fetch to one of them
		// carries X-CS-Parent-Activation, which links the activation it starts
		// to the calling one; a fetch to any other host never does. Empty, the
		// default, sends the header nowhere.
		ParentActivationHosts []string `yaml:"parent_activation_hosts"`
		Workers               struct {
			Threads     int `yaml:"threads"`
			MaxInflight int `yaml:"max_inflight"`
		} `yaml:"workers"`
		// Isolation says where the code of functions runs.
		Isolation struct {
			// Mode is IsolationProcess, the default of a configuration
			// file, or IsolationNone.
			Mode string `yaml:"mode"`
			// Spare is how many fresh processes are kept ready. Below 1
			// means DefaultIsolationSpare.
			Spare int `yaml:"spare"`
			// Keep is how many processes that ran a function are kept for
			// the next invocation of the same version of it. Nil means
			// DefaultIsolationKeep; zero keeps none, so that every
			// invocation runs in a process nothing ran in before.
			Keep *int `yaml:"keep"`
		} `yaml:"isolation"`
		Cache struct {
			BundlesMax int `yaml:"bundles_max"`
			BytesMax   int `yaml:"bytes_max"`
		} `yaml:"cache"`
		Limits struct {
			MaxResultBytes int `yaml:"max_result_bytes"`
			MaxErrorBytes  int `yaml:"max_error_bytes"`
			MaxLogBytes    int `yaml:"max_log_bytes"`
		} `yaml:"limits"`
		// Retry holds the operator-wide default RetryPolicy applied to
		// async invocations whose trigger envelope does not embed an
		// explicit policy. See wiki/Managing-Functions-Retries.md "Retry & DLQ".
		Retry struct {
			MaxAttempts     int      `yaml:"max_attempts"`
			BaseMs          int64    `yaml:"base_ms"`
			MaxMs           int64    `yaml:"max_ms"`
			JitterPct       int      `yaml:"jitter_pct"`
			RetryableErrors []string `yaml:"retryable_errors"`
			DLQTopic        string   `yaml:"dlq_topic"`
		} `yaml:"retry"`
	} `yaml:"cs_invoker_pool"`

	// CSScheduler is ignored. Schedules are produced by codeQ, and Sous has
	// no scheduler of its own any more; the block is still read so that
	// older files load.
	CSScheduler struct {
		TickMS         int `yaml:"tick_ms"`
		MaxCatchupTick int `yaml:"max_catchup_ticks"`
		LeaderElection struct {
			Enabled   bool   `yaml:"enabled"`
			LeaseName string `yaml:"lease_name"`
		} `yaml:"leader_election"`
	} `yaml:"cs_scheduler"`

	CSCadencePoller struct {
		Cadence struct {
			Addr string `yaml:"addr"`
		} `yaml:"cadence"`
		RefreshSeconds int `yaml:"refresh_seconds"`
		Heartbeat      struct {
			MaxPerSecond int `yaml:"max_per_second"`
		} `yaml:"heartbeat"`
		Limits struct {
			MaxInflightTasksDefault int `yaml:"max_inflight_tasks_default"`
		} `yaml:"limits"`
	} `yaml:"cs_cadence_poller"`
}

// HTTPServer is the HTTP listener of a role. A timeout left out, or zero,
// takes the role's default.
type HTTPServer struct {
	Addr string `yaml:"addr"`
	// ReadTimeoutMS bounds reading a request, its body included.
	ReadTimeoutMS int `yaml:"read_timeout_ms"`
	// WriteTimeoutMS bounds the time from the end of a request's headers to
	// the end of its answer. A request that waits for a function counts it
	// from the function's deadline instead, so that the function may use
	// its whole timeout.
	WriteTimeoutMS int `yaml:"write_timeout_ms"`
	// IdleTimeoutMS bounds how long a kept-alive connection waits for its
	// next request.
	IdleTimeoutMS int `yaml:"idle_timeout_ms"`
}

// ServerTimeouts are the timeouts of an HTTP listener.
type ServerTimeouts struct {
	Read, Write, Idle time.Duration
}

// ControlTimeouts returns the timeouts of the control plane's listener
// (cs_control.http). The defaults are 10 s to read a request, 30 s to write
// its answer and 60 s for an idle connection.
func (c Config) ControlTimeouts() ServerTimeouts {
	return c.CSControl.HTTP.timeouts(ServerTimeouts{Read: 10 * time.Second, Write: 30 * time.Second, Idle: 60 * time.Second})
}

// GatewayTimeouts returns the timeouts of the HTTP gateway's listener
// (cs_http_gateway.http). The defaults are 15 s to read a request, 60 s to
// write its answer and 60 s for an idle connection.
func (c Config) GatewayTimeouts() ServerTimeouts {
	return c.CSHTTPGateway.HTTP.timeouts(ServerTimeouts{Read: 15 * time.Second, Write: 60 * time.Second, Idle: 60 * time.Second})
}

// DefaultShutdownGrace is how long requests in flight get to finish when the
// process stops and server.shutdown_grace_ms is not set.
const DefaultShutdownGrace = 10 * time.Second

// ShutdownGrace returns how long requests in flight get to finish when the
// process is told to stop (server.shutdown_grace_ms).
func (c Config) ShutdownGrace() time.Duration {
	return millisOr(c.Server.ShutdownGraceMS, DefaultShutdownGrace)
}

func (h HTTPServer) timeouts(defaults ServerTimeouts) ServerTimeouts {
	return ServerTimeouts{
		Read:  millisOr(h.ReadTimeoutMS, defaults.Read),
		Write: millisOr(h.WriteTimeoutMS, defaults.Write),
		Idle:  millisOr(h.IdleTimeoutMS, defaults.Idle),
	}
}

// validate checks the listener's settings; name is where they are.
func (h HTTPServer) validate(name string) error {
	if h.Addr == "" {
		return fmt.Errorf("%s.addr is required", name)
	}
	for _, timeout := range []struct {
		field string
		ms    int
	}{{"read_timeout_ms", h.ReadTimeoutMS}, {"write_timeout_ms", h.WriteTimeoutMS}, {"idle_timeout_ms", h.IdleTimeoutMS}} {
		if timeout.ms < 0 {
			return fmt.Errorf("%s.%s must not be negative (got %d)", name, timeout.field, timeout.ms)
		}
	}
	return nil
}

func millisOr(ms int, fallback time.Duration) time.Duration {
	if ms <= 0 {
		return fallback
	}
	return time.Duration(ms) * time.Millisecond
}

// Where the code of functions runs (cs_invoker_pool.isolation.mode).
const (
	// IsolationProcess runs every invocation in a process of its own, held
	// to the function's memory and processor time. A function that breaks
	// its process, or fills it, takes nothing else with it.
	IsolationProcess = "process"
	// IsolationNone runs functions inside the invoker. It is faster by the
	// hand-over to a process and has no memory limit for cs-js: for
	// installations that run only code they trust.
	IsolationNone = "none"
)

// DefaultIsolationSpare is how many processes an invoker keeps ready when
// the configuration does not say.
const DefaultIsolationSpare = 4

// DefaultIsolationKeep is how many processes an invoker keeps for functions
// that ran, when the configuration does not say.
const DefaultIsolationKeep = 32

// MaxIsolationSpare bounds cs_invoker_pool.isolation.spare, and
// MaxIsolationKeep bounds cs_invoker_pool.isolation.keep: every process
// holds memory while it waits.
const (
	MaxIsolationSpare = 256
	MaxIsolationKeep  = 4096
)

// defaultIsolation is the isolation of a configuration file that names none:
// a process for each function, wherever the system can do that.
func defaultIsolation() string {
	if goruntime.GOOS == "windows" {
		return IsolationNone
	}
	return IsolationProcess
}

func Load(path string) (Config, error) {
	var cfg Config
	b, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return cfg, err
	}
	overrideEnv(&cfg)
	syncPluginConfig(&cfg)
	// A configuration file that does not say runs functions in processes of
	// their own. A Config built in code, as tests build them, runs them in
	// place unless it says otherwise.
	if strings.TrimSpace(cfg.CSInvokerPool.Isolation.Mode) == "" {
		cfg.CSInvokerPool.Isolation.Mode = defaultIsolation()
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func overrideEnv(cfg *Config) {
	if v := os.Getenv("CS_CLUSTER_NAME"); v != "" {
		cfg.ClusterName = v
	}
	if v := os.Getenv("CS_ENVIRONMENT"); v != "" {
		cfg.Environment = v
	}
	if v := os.Getenv("CS_CEFASDB_ADDR"); v != "" {
		cfg.Plugins.Persistence.CefasDB.Addr = v
	}
	if v := os.Getenv("CS_CEFASDB_CREDENTIAL"); v != "" {
		cfg.Plugins.Persistence.CefasDB.Credential = v
	}
	if v := os.Getenv("CS_CODEQ_BASE_URL"); v != "" {
		cfg.Plugins.Messaging.CodeQ.BaseURL = v
	}
	if v := os.Getenv("CS_CODEQ_CREDENTIAL"); v != "" {
		cfg.Plugins.Messaging.CodeQ.Credential = v
	}
	if v := os.Getenv("CS_TIKTI_INTROSPECTION_URL"); v != "" {
		cfg.Tikti.IntrospectionURL = v
		cfg.Plugins.AuthN.Tikti.IntrospectionURL = v
	}
	if v := os.Getenv("CS_TIKTI_API_KEY"); v != "" {
		cfg.Tikti.APIKey = v
		cfg.Plugins.AuthN.Tikti.APIKey = v
	}
	if v := os.Getenv("CS_TIKTI_CACHE_TTL_SECONDS"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			cfg.Tikti.CacheTTLSeconds = parsed
			cfg.Plugins.AuthN.Tikti.CacheTTLSeconds = parsed
		}
	}
}

func syncPluginConfig(cfg *Config) {
	if cfg.Plugins.AuthN.Driver == "" {
		cfg.Plugins.AuthN.Driver = "tikti"
	}
	if cfg.Plugins.Persistence.Driver == "" {
		cfg.Plugins.Persistence.Driver = "cefasdb"
	}
	if cfg.Plugins.Messaging.Driver == "" {
		cfg.Plugins.Messaging.Driver = "codeq"
	}
	if cfg.Plugins.Audit.Sink == "" {
		cfg.Plugins.Audit.Sink = "stdout"
	}
	if cfg.Plugins.Secrets.Driver == "" {
		cfg.Plugins.Secrets.Driver = "memory"
	}
	if cfg.Plugins.Secrets.Vault.KVMount == "" {
		cfg.Plugins.Secrets.Vault.KVMount = "secret"
	}
	if cfg.Plugins.Secrets.Vault.TokenEnv == "" {
		cfg.Plugins.Secrets.Vault.TokenEnv = "VAULT_TOKEN"
	}
	if cfg.Plugins.Secrets.Vault.TimeoutMS <= 0 {
		cfg.Plugins.Secrets.Vault.TimeoutMS = 2000
	}

	if cfg.Plugins.AuthN.Tikti.IntrospectionURL == "" {
		cfg.Plugins.AuthN.Tikti.IntrospectionURL = cfg.Tikti.IntrospectionURL
	}
	if cfg.Plugins.AuthN.Tikti.CacheTTLSeconds == 0 {
		cfg.Plugins.AuthN.Tikti.CacheTTLSeconds = cfg.Tikti.CacheTTLSeconds
	}
	if cfg.Plugins.AuthN.Tikti.APIKey == "" {
		cfg.Plugins.AuthN.Tikti.APIKey = cfg.Tikti.APIKey
	}

	tokenURL := ""
	if issuer := strings.TrimRight(cfg.Plugins.AuthN.Tikti.IssuerURL, "/"); issuer != "" {
		tokenURL = issuer + tikti.TokenPath
	}

	cefasdb := &cfg.Plugins.Persistence.CefasDB
	if cefasdb.TokenURL == "" {
		cefasdb.TokenURL = tokenURL
	}
	if cefasdb.TablePrefix == "" {
		cefasdb.TablePrefix = "sous"
	}
	if cefasdb.TimeoutMS <= 0 {
		cefasdb.TimeoutMS = 3000
	}

	codeq := &cfg.Plugins.Messaging.CodeQ
	if codeq.TokenURL == "" {
		codeq.TokenURL = tokenURL
	}
	if codeq.Topics.Invoke == "" {
		codeq.Topics.Invoke = "cs.invoke"
	}
	if codeq.Topics.Schedule == "" {
		codeq.Topics.Schedule = "cs.schedule"
	}
	if codeq.Topics.DLQInvoke == "" {
		codeq.Topics.DLQInvoke = "cs.dlq.invoke"
	}

	// Keep legacy fields hydrated for transitional compatibility.
	if cfg.Tikti.IntrospectionURL == "" {
		cfg.Tikti.IntrospectionURL = cfg.Plugins.AuthN.Tikti.IntrospectionURL
	}
	if cfg.Tikti.CacheTTLSeconds == 0 {
		cfg.Tikti.CacheTTLSeconds = cfg.Plugins.AuthN.Tikti.CacheTTLSeconds
	}
	if cfg.Tikti.APIKey == "" {
		cfg.Tikti.APIKey = cfg.Plugins.AuthN.Tikti.APIKey
	}
}

func (c Config) Validate() error {
	if strings.TrimSpace(c.ClusterName) == "" {
		return errors.New("cluster_name is required")
	}
	if strings.TrimSpace(c.Environment) == "" {
		return errors.New("environment is required")
	}
	if c.Plugins.AuthN.Driver == "" {
		return errors.New("plugins.authn.driver is required")
	}
	if c.Plugins.Persistence.Driver == "" {
		return errors.New("plugins.persistence.driver is required")
	}
	if c.Plugins.Messaging.Driver == "" {
		return errors.New("plugins.messaging.driver is required")
	}

	switch c.Plugins.AuthN.Driver {
	case "tikti":
		// Sous never starts without an identity provider behind it.
		if strings.TrimSpace(c.Plugins.AuthN.Tikti.IssuerURL) == "" {
			return errors.New("plugins.authn.tikti.issuer_url is required")
		}
		if strings.TrimSpace(c.Plugins.AuthN.Tikti.Audience) == "" {
			return errors.New("plugins.authn.tikti.audience is required")
		}
	default:
		return fmt.Errorf("unsupported authn plugin driver: %s", c.Plugins.AuthN.Driver)
	}

	switch c.Plugins.Persistence.Driver {
	case "cefasdb":
		// Sous never starts without a database behind it.
		cefasdb := c.Plugins.Persistence.CefasDB
		if strings.TrimSpace(cefasdb.Addr) == "" {
			return errors.New("plugins.persistence.cefasdb.addr is required")
		}
		if strings.TrimSpace(cefasdb.TokenURL) == "" {
			return errors.New("plugins.persistence.cefasdb.token_url is required")
		}
		if strings.TrimSpace(cefasdb.Credential) == "" && strings.TrimSpace(cefasdb.CredentialFile) == "" {
			return errors.New("plugins.persistence.cefasdb.credential or credential_file is required: a Tikti API key of the tenant reserved for this installation")
		}
	default:
		return fmt.Errorf("unsupported persistence plugin driver: %s", c.Plugins.Persistence.Driver)
	}

	switch c.Plugins.Messaging.Driver {
	case "codeq":
		// Sous never starts without a queue behind it.
		codeq := c.Plugins.Messaging.CodeQ
		if strings.TrimSpace(codeq.BaseURL) == "" {
			return errors.New("plugins.messaging.codeq.base_url is required")
		}
		if strings.TrimSpace(codeq.TokenURL) == "" {
			return errors.New("plugins.messaging.codeq.token_url is required")
		}
		if strings.TrimSpace(codeq.Credential) == "" && strings.TrimSpace(codeq.CredentialFile) == "" {
			return errors.New("plugins.messaging.codeq.credential or credential_file is required: a Tikti API key of the tenant reserved for this installation")
		}
	default:
		return fmt.Errorf("unsupported messaging plugin driver: %s", c.Plugins.Messaging.Driver)
	}

	switch c.Plugins.Secrets.Driver {
	case "memory":
		// The seed map is allowed to be empty; resolution of an unknown
		// secret will then surface CS_SECRET_NOT_FOUND.
	case "vault":
		if strings.TrimSpace(c.Plugins.Secrets.Vault.Addr) == "" {
			return errors.New("plugins.secrets.vault.addr is required")
		}
	default:
		return fmt.Errorf("unsupported secrets plugin driver: %s", c.Plugins.Secrets.Driver)
	}

	if c.Server.ShutdownGraceMS < 0 {
		return fmt.Errorf("server.shutdown_grace_ms must not be negative (got %d)", c.Server.ShutdownGraceMS)
	}
	if err := c.CSControl.HTTP.validate("cs_control.http"); err != nil {
		return err
	}
	if err := c.CSHTTPGateway.HTTP.validate("cs_http_gateway.http"); err != nil {
		return err
	}
	if c.CSInvokerPool.HTTP.Addr == "" {
		return errors.New("cs_invoker_pool.http.addr is required")
	}
	if c.CSControl.Limits.MaxBundleBytes <= 0 {
		return fmt.Errorf("cs_control.limits.max_bundle_bytes must be > 0")
	}
	if c.CSControl.Limits.DraftTTLSeconds <= 0 {
		return fmt.Errorf("cs_control.limits.draft_ttl_seconds must be > 0")
	}
	if c.CSControl.Limits.ActTTLSeconds <= 0 {
		return fmt.Errorf("cs_control.limits.activation_ttl_seconds must be > 0")
	}
	// Every attempt but the last uses up a delivery of its message, and the
	// queue dead-letters a message that was delivered too often.
	if attempts := c.CSInvokerPool.Retry.MaxAttempts; attempts < 0 || attempts > MaxRetryAttempts {
		return fmt.Errorf("cs_invoker_pool.retry.max_attempts must be between 0 and %d (got %d)", MaxRetryAttempts, attempts)
	}
	switch mode := c.CSInvokerPool.Isolation.Mode; mode {
	case "", IsolationProcess, IsolationNone:
	default:
		return fmt.Errorf("cs_invoker_pool.isolation.mode must be %q or %q (got %q)", IsolationProcess, IsolationNone, mode)
	}
	if spare := c.CSInvokerPool.Isolation.Spare; spare > MaxIsolationSpare {
		return fmt.Errorf("cs_invoker_pool.isolation.spare must be at most %d (got %d)", MaxIsolationSpare, spare)
	}
	if keep := c.CSInvokerPool.Isolation.Keep; keep != nil && (*keep < 0 || *keep > MaxIsolationKeep) {
		return fmt.Errorf("cs_invoker_pool.isolation.keep must be between 0 and %d (got %d)", MaxIsolationKeep, *keep)
	}
	if raw := strings.TrimSpace(c.CSInvokerPool.URL); raw != "" {
		if u, err := url.Parse(raw); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("cs_invoker_pool.url must be an http or https URL (got %q)", raw)
		}
	}
	for _, host := range c.CSInvokerPool.ParentActivationHosts {
		if !isHostName(host) {
			return fmt.Errorf("cs_invoker_pool.parent_activation_hosts must hold host names, without scheme, port or path (got %q)", host)
		}
	}
	return nil
}

// isHostName reports whether s is a bare host name or IP address: what a URL
// has between its scheme and its port.
func isHostName(s string) bool {
	if s == "" || strings.ContainsAny(s, "/?#@ \t\n") {
		return false
	}
	if _, _, err := net.SplitHostPort(s); err == nil {
		return false // it has a port
	}
	return true
}

// MaxRetryAttempts is how often, at most, work that nobody waits for runs.
const MaxRetryAttempts = 10
