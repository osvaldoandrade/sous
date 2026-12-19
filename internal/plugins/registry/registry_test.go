package registry_test

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/config"
	_ "github.com/osvaldoandrade/sous/internal/plugins/drivers"
	"github.com/osvaldoandrade/sous/internal/plugins/registry"
)

func TestNewProvidersFromRegisteredDrivers(t *testing.T) {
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

	authnProvider, err := registry.NewAuthN(cfg)
	if err != nil {
		t.Fatalf("authn provider: %v", err)
	}
	if authnProvider.Name() != "tikti" {
		t.Fatalf("unexpected authn provider name: %s", authnProvider.Name())
	}

	persistenceProvider, err := registry.NewPersistence(cfg)
	if err != nil {
		t.Fatalf("persistence provider: %v", err)
	}
	if persistenceProvider == nil {
		t.Fatal("expected persistence provider")
	}
	_ = persistenceProvider.Close()

	messagingProvider, err := registry.NewMessaging(cfg)
	if err != nil {
		t.Fatalf("messaging provider: %v", err)
	}
	if messagingProvider == nil {
		t.Fatal("expected messaging provider")
	}
	_ = messagingProvider.Close()

	secretsProvider, err := registry.NewSecrets(cfg)
	if err != nil {
		t.Fatalf("secrets provider: %v", err)
	}
	if secretsProvider == nil {
		t.Fatal("expected secrets provider")
	}
	_ = secretsProvider.Close()
}

func TestUnknownDriverReturnsError(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.AuthN.Driver = "unknown"
	if _, err := registry.NewAuthN(cfg); err == nil {
		t.Fatal("expected unknown authn driver error")
	}

	cfg.Plugins.Persistence.Driver = "unknown"
	if _, err := registry.NewPersistence(cfg); err == nil {
		t.Fatal("expected unknown persistence driver error")
	}

	cfg.Plugins.Messaging.Driver = "unknown"
	if _, err := registry.NewMessaging(cfg); err == nil {
		t.Fatal("expected unknown messaging driver error")
	}

	cfg.Plugins.Secrets.Driver = "unknown"
	if _, err := registry.NewSecrets(cfg); err == nil {
		t.Fatal("expected unknown secrets driver error")
	}
}
