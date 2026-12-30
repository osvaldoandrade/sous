package config

import (
	"errors"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/internal/tikti"
)

// LegacyTikti is the former place of the Tikti settings (tikti), still read
// so that older files load. Plugins.AuthN.Tikti is the current one; the two
// are kept in step (syncPluginConfig).
type LegacyTikti struct {
	IntrospectionURL string `yaml:"introspection_url"`
	CacheTTLSeconds  int    `yaml:"cache_ttl_seconds"`
	APIKey           string `yaml:"api_key"`
}

// Plugins chooses the adapters of the services Sous runs with, by driver,
// and configures them (plugins).
type Plugins struct {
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
			// APIKey is the API key of the Tikti installation, which
			// Tikti asks of whoever signs an account in or exchanges a
			// sign-in for a token. The consumers of codeQ need it (see
			// plugins.messaging.codeq.worker). APIKeyFile reads it from
			// a file instead.
			APIKey     string `yaml:"api_key"`
			APIKeyFile string `yaml:"api_key_file"`
			// Deprecated: token introspection is no longer used. The
			// fields are still parsed so older files load.
			IntrospectionURL string `yaml:"introspection_url"`
			CacheTTLSeconds  int    `yaml:"cache_ttl_seconds"`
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
			// WorkerStreamAddr and ProducerStreamAddr are the gRPC
			// streams of codeQ (its workerStreamAddr and
			// producerStreamAddr), as host:port. The consumers take
			// their tasks from the first, and the invocations nobody
			// waits for are created over the second. Without one, the
			// HTTP API at BaseURL does its work.
			WorkerStreamAddr   string `yaml:"worker_stream_addr"`
			ProducerStreamAddr string `yaml:"producer_stream_addr"`
			// TokenURL is Tikti's OAuth 2.0 token endpoint, where API
			// keys are exchanged for the access tokens with which
			// codeQ lets a producer create tasks. It defaults to
			// <plugins.authn.tikti.issuer_url>/v1/oauth2/token.
			TokenURL string `yaml:"token_url"`
			// Credential is a Tikti API key of the tenant reserved for
			// this installation's own queues. CredentialFile reads it
			// from a file instead.
			Credential     string `yaml:"credential"`
			CredentialFile string `yaml:"credential_file"`
			// Worker is how the consumers get their tokens. codeQ lets a
			// token work on tasks only when it lists their commands, in
			// the claim eventTypes, and Tikti writes that claim only
			// into the token it exchanges for the sign-in of an account.
			Worker struct {
				// AccountsURL is Tikti's accounts API, where an
				// account signs in and exchanges the sign-in. It
				// defaults to <plugins.authn.tikti.issuer_url>/v1/accounts.
				AccountsURL string `yaml:"accounts_url"`
				// Account is the e-mail address and the password, as
				// address:password, of an account of the tenant
				// reserved for this installation. AccountFile reads
				// it from a file instead.
				Account     string `yaml:"account"`
				AccountFile string `yaml:"account_file"`
			} `yaml:"worker"`
			Topics struct {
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
}

// syncPluginConfig gives the plugins their default drivers and settings,
// and keeps the legacy Tikti block and the current one in step.
func syncPluginConfig(cfg *Config) {
	defaultDrivers(&cfg.Plugins)
	syncLegacyTikti(cfg)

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
	if issuer := strings.TrimRight(cfg.Plugins.AuthN.Tikti.IssuerURL, "/"); codeq.Worker.AccountsURL == "" && issuer != "" {
		codeq.Worker.AccountsURL = issuer + tikti.AccountsPath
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

// defaultDrivers names the driver of every plugin the file names none for,
// and the defaults of the Vault driver.
func defaultDrivers(p *Plugins) {
	if p.AuthN.Driver == "" {
		p.AuthN.Driver = "tikti"
	}
	if p.Persistence.Driver == "" {
		p.Persistence.Driver = "cefasdb"
	}
	if p.Messaging.Driver == "" {
		p.Messaging.Driver = "codeq"
	}
	if p.Audit.Sink == "" {
		p.Audit.Sink = "stdout"
	}
	if p.Secrets.Driver == "" {
		p.Secrets.Driver = "memory"
	}
	if p.Secrets.Vault.KVMount == "" {
		p.Secrets.Vault.KVMount = "secret"
	}
	if p.Secrets.Vault.TokenEnv == "" {
		p.Secrets.Vault.TokenEnv = "VAULT_TOKEN"
	}
	if p.Secrets.Vault.TimeoutMS <= 0 {
		p.Secrets.Vault.TimeoutMS = 2000
	}
}

// syncLegacyTikti takes into the current Tikti block what only the legacy
// one says.
func syncLegacyTikti(cfg *Config) {
	if cfg.Plugins.AuthN.Tikti.IntrospectionURL == "" {
		cfg.Plugins.AuthN.Tikti.IntrospectionURL = cfg.Tikti.IntrospectionURL
	}
	if cfg.Plugins.AuthN.Tikti.CacheTTLSeconds == 0 {
		cfg.Plugins.AuthN.Tikti.CacheTTLSeconds = cfg.Tikti.CacheTTLSeconds
	}
	if cfg.Plugins.AuthN.Tikti.APIKey == "" {
		cfg.Plugins.AuthN.Tikti.APIKey = cfg.Tikti.APIKey
	}
}

// validate checks that every plugin names a driver Sous has, with what that
// driver needs. Sous never starts without an identity provider, a database
// and a queue behind it.
func (p Plugins) validate() error {
	if p.AuthN.Driver == "" {
		return errors.New("plugins.authn.driver is required")
	}
	if p.Persistence.Driver == "" {
		return errors.New("plugins.persistence.driver is required")
	}
	if p.Messaging.Driver == "" {
		return errors.New("plugins.messaging.driver is required")
	}
	for _, check := range []func() error{p.validateAuthN, p.validatePersistence, p.validateMessaging, p.validateSecrets} {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

func (p Plugins) validateAuthN() error {
	switch p.AuthN.Driver {
	case "tikti":
		if strings.TrimSpace(p.AuthN.Tikti.IssuerURL) == "" {
			return errors.New("plugins.authn.tikti.issuer_url is required")
		}
		if strings.TrimSpace(p.AuthN.Tikti.Audience) == "" {
			return errors.New("plugins.authn.tikti.audience is required")
		}
		return nil
	default:
		return fmt.Errorf("unsupported authn plugin driver: %s", p.AuthN.Driver)
	}
}

func (p Plugins) validatePersistence() error {
	switch p.Persistence.Driver {
	case "cefasdb":
		cefasdb := p.Persistence.CefasDB
		if strings.TrimSpace(cefasdb.Addr) == "" {
			return errors.New("plugins.persistence.cefasdb.addr is required")
		}
		if strings.TrimSpace(cefasdb.TokenURL) == "" {
			return errors.New("plugins.persistence.cefasdb.token_url is required")
		}
		if strings.TrimSpace(cefasdb.Credential) == "" && strings.TrimSpace(cefasdb.CredentialFile) == "" {
			return errors.New("plugins.persistence.cefasdb.credential or credential_file is required: a Tikti API key of the tenant reserved for this installation")
		}
		return nil
	default:
		return fmt.Errorf("unsupported persistence plugin driver: %s", p.Persistence.Driver)
	}
}

func (p Plugins) validateMessaging() error {
	switch p.Messaging.Driver {
	case "codeq":
		codeq := p.Messaging.CodeQ
		if strings.TrimSpace(codeq.BaseURL) == "" {
			return errors.New("plugins.messaging.codeq.base_url is required")
		}
		if strings.TrimSpace(codeq.TokenURL) == "" {
			return errors.New("plugins.messaging.codeq.token_url is required")
		}
		if strings.TrimSpace(codeq.Credential) == "" && strings.TrimSpace(codeq.CredentialFile) == "" {
			return errors.New("plugins.messaging.codeq.credential or credential_file is required: a Tikti API key of the tenant reserved for this installation")
		}
		return nil
	default:
		return fmt.Errorf("unsupported messaging plugin driver: %s", p.Messaging.Driver)
	}
}

// ValidateConsumers checks what only a process that works on the queues
// needs, the invoker: the account that its consumers sign in with, and the
// API key of the Tikti installation, which the sign-in takes. The processes
// that only create tasks start without them, and need not hold them.
func (p Plugins) ValidateConsumers() error {
	if p.Messaging.Driver != "codeq" {
		return nil
	}
	worker := p.Messaging.CodeQ.Worker
	if strings.TrimSpace(worker.AccountsURL) == "" {
		return errors.New("plugins.messaging.codeq.worker.accounts_url is required")
	}
	if strings.TrimSpace(worker.Account) == "" && strings.TrimSpace(worker.AccountFile) == "" {
		return errors.New("plugins.messaging.codeq.worker.account or account_file is required: the e-mail address and the password, as address:password, of an account of the tenant reserved for this installation")
	}
	if strings.TrimSpace(p.AuthN.Tikti.APIKey) == "" && strings.TrimSpace(p.AuthN.Tikti.APIKeyFile) == "" {
		return errors.New("plugins.authn.tikti.api_key or api_key_file is required: the API key of the Tikti installation, with which the consumers of codeQ get their tokens")
	}
	return nil
}

func (p Plugins) validateSecrets() error {
	switch p.Secrets.Driver {
	case "memory":
		// The seed map is allowed to be empty; resolution of an unknown
		// secret will then surface CS_SECRET_NOT_FOUND.
		return nil
	case "vault":
		if strings.TrimSpace(p.Secrets.Vault.Addr) == "" {
			return errors.New("plugins.secrets.vault.addr is required")
		}
		return nil
	default:
		return fmt.Errorf("unsupported secrets plugin driver: %s", p.Secrets.Driver)
	}
}
