package main

import (
	"fmt"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/plugins/authn/tikti"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging/codeq"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/vault"
)

// This file is where cs-server chooses the adapters of the services it runs
// with, by the drivers the configuration names. Nothing else in the module
// imports a concrete adapter (internal/archtest holds it to that).

// newAuthN builds the verifier of tokens named by plugins.authn.driver.
func newAuthN(cfg config.Config) (authz.Provider, error) {
	switch driver := cfg.Plugins.AuthN.Driver; driver {
	case "tikti":
		return tikti.NewFromConfig(cfg)
	default:
		return nil, fmt.Errorf("authn plugin not found: %s", driver)
	}
}

// newPersistence builds the storage named by plugins.persistence.driver.
func newPersistence(cfg config.Config) (persistence.Provider, error) {
	switch driver := cfg.Plugins.Persistence.Driver; driver {
	case "cefasdb":
		return cefasdb.NewFromConfig(cfg)
	default:
		return nil, fmt.Errorf("persistence plugin not found: %s", driver)
	}
}

// newSecrets builds the secrets provider named by plugins.secrets.driver.
func newSecrets(cfg config.Config) (secrets.Provider, error) {
	switch driver := cfg.Plugins.Secrets.Driver; driver {
	case "memory":
		return memory.NewFromConfig(cfg)
	case "vault":
		return vault.NewFromConfig(cfg)
	default:
		return nil, fmt.Errorf("secrets plugin not found: %s", driver)
	}
}

// newMessaging builds the queue named by plugins.messaging.driver. codeQ
// reads the credentials of tenants from tenantSecrets.
func newMessaging(cfg config.Config, tenantSecrets secrets.Provider, opts ...codeq.Option) (messaging.Provider, error) {
	switch driver := cfg.Plugins.Messaging.Driver; driver {
	case "codeq":
		return codeq.NewFromConfig(cfg, tenantSecrets, opts...)
	default:
		return nil, fmt.Errorf("messaging plugin not found: %s", driver)
	}
}
