package main

import (
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/config"
)

// The drivers the configuration names are the adapters cs-server builds.
func TestTheConfiguredDriversAreBuilt(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.AuthN.Driver = "tikti"
	cfg.Plugins.AuthN.Tikti.IssuerURL = "http://tikti.example.com"
	cfg.Plugins.AuthN.Tikti.Audience = "sous"
	cfg.Plugins.AuthN.Tikti.CacheTTLSeconds = 60
	cfg.Plugins.Persistence.Driver = "cefasdb"
	cfg.Plugins.Persistence.CefasDB.Addr = "localhost:9090"
	cfg.Plugins.Persistence.CefasDB.TokenURL = "http://tikti.example.com/v1/oauth2/token"
	cfg.Plugins.Persistence.CefasDB.Credential = "tk_test"
	cfg.Plugins.Persistence.CefasDB.TablePrefix = "sous"
	cfg.Plugins.Messaging.Driver = "codeq"
	cfg.Plugins.Messaging.CodeQ.BaseURL = "http://localhost:8080"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://tikti.example.com/v1/oauth2/token"
	cfg.Plugins.Messaging.CodeQ.Credential = "tk_test"
	cfg.Plugins.Messaging.CodeQ.Topics.Invoke = "cs.invoke"
	cfg.Plugins.Secrets.Driver = "memory"

	authn, err := newAuthN(cfg)
	if err != nil {
		t.Fatalf("authn: %v", err)
	}
	if authn.Name() != "tikti" {
		t.Fatalf("authn driver = %s", authn.Name())
	}
	store, err := newPersistence(cfg)
	if err != nil || store == nil {
		t.Fatalf("persistence: %v", err)
	}
	_ = store.Close()
	tenantSecrets, err := newSecrets(cfg)
	if err != nil || tenantSecrets == nil {
		t.Fatalf("secrets: %v", err)
	}
	defer tenantSecrets.Close()
	broker, err := newMessaging(cfg, tenantSecrets)
	if err != nil || broker == nil {
		t.Fatalf("messaging: %v", err)
	}
	_ = broker.Close()
	cfg.Plugins.Secrets.Driver = "vault"
	cfg.Plugins.Secrets.Vault.Addr = "http://vault.example.com:8200"
	if vault, err := newSecrets(cfg); err != nil || vault == nil {
		t.Fatalf("vault secrets: %v", err)
	}
}

// A driver that cs-server does not have is named in the error.
func TestAnUnknownDriverIsRefused(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.AuthN.Driver = "unknown"
	cfg.Plugins.Persistence.Driver = "unknown"
	cfg.Plugins.Messaging.Driver = "unknown"
	cfg.Plugins.Secrets.Driver = "unknown"
	for name, build := range map[string]func() error{
		"authn":       func() error { _, err := newAuthN(cfg); return err },
		"persistence": func() error { _, err := newPersistence(cfg); return err },
		"messaging":   func() error { _, err := newMessaging(cfg, nil); return err },
		"secrets":     func() error { _, err := newSecrets(cfg); return err },
	} {
		if err := build(); err == nil || !strings.Contains(err.Error(), name+" plugin not found: unknown") {
			t.Errorf("%s: error = %v", name, err)
		}
	}
}
