package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The Cadence section names the frontend's gRPC API and how to reach it; the
// environment can name another address.
func TestTheCadenceFrontendSettings(t *testing.T) {
	example, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := strings.Replace(string(example), "cs_cadence_poller:\n  cadence:\n", `cs_cadence_poller:
  cadence:
    identity: sous-a
    tls:
      enabled: true
      ca_file: /etc/cadence/ca.pem
      server_name: frontend.cadence
`, 1)
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	frontend := cfg.CSCadencePoller.Cadence
	if frontend.Addr != "localhost:7833" || frontend.Identity != "sous-a" || !frontend.TLS.Enabled ||
		frontend.TLS.CAFile != "/etc/cadence/ca.pem" || frontend.TLS.ServerName != "frontend.cadence" {
		t.Fatalf("cadence frontend = %+v", frontend)
	}
	t.Setenv("CS_CADENCE_ADDR", "cadence:7833")
	if cfg, err = Load(path); err != nil || cfg.CSCadencePoller.Cadence.Addr != "cadence:7833" {
		t.Fatalf("with CS_CADENCE_ADDR: %q, %v", cfg.CSCadencePoller.Cadence.Addr, err)
	}
}

func TestACadenceClientCertificateNeedsItsKey(t *testing.T) {
	cfg := validConfigForTests()
	cfg.CSCadencePoller.Cadence.TLS.CertFile = "client.pem"
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "cs_cadence_poller.cadence.tls") {
		t.Fatalf("Validate() = %v, want an error about the client certificate", err)
	}
	cfg.CSCadencePoller.Cadence.TLS.KeyFile = "client.key"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
}

// The file gives each tenant its Cadence domains, and a domain to one tenant
// at most.
func TestTheFileGivesEachTenantItsCadenceDomains(t *testing.T) {
	example, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	const anchor = "cs_cadence_poller:\n"
	if !strings.Contains(string(example), anchor) {
		t.Fatal("config.example.yaml no longer has the Cadence section this test edits")
	}
	load := func(block string) (Config, error) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(strings.Replace(string(example), anchor, anchor+block, 1)), 0o600); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}
	cfg, err := load("  tenant_domains:\n    acme: [orders, billing]\n    globex: [shipping]\n")
	if err != nil {
		t.Fatal(err)
	}
	domains := cfg.CSCadencePoller.TenantDomains
	if !domains.Owns("acme", "billing") || !domains.Owns("globex", "shipping") || domains.Owns("acme", "shipping") {
		t.Fatalf("tenant_domains = %v", domains)
	}
	if _, err := load("  tenant_domains:\n    acme: [orders]\n    globex: [orders]\n"); err == nil || !strings.Contains(err.Error(), "cs_cadence_poller.tenant_domains") {
		t.Fatalf("a domain of two tenants: Load() = %v, want an error naming tenant_domains", err)
	}
	if cfg, err := Load(writeExample(t, string(example))); err != nil || len(cfg.CSCadencePoller.TenantDomains) != 0 {
		t.Fatalf("the example gives domains %v (%v): a tenant left out uses none", cfg.CSCadencePoller.TenantDomains, err)
	}
}

// writeExample writes body as a configuration file and returns its path.
func writeExample(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// A file that does not say where the Cadence poller listens keeps the port
// the role had while it could not be set; one that names an address keeps
// its word.
func TestTheCadencePollerListensWhereTheFileSays(t *testing.T) {
	example, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	const block = "\n  http:\n    addr: :8084\n"
	if !strings.Contains(string(example), block) {
		t.Fatal("config.example.yaml no longer has the address of the Cadence poller this test edits")
	}
	if DefaultCadencePollerAddr != ":8084" {
		t.Fatalf("the default is %q: an installation that names no address would move its poller from :8084", DefaultCadencePollerAddr)
	}
	for body, want := range map[string]string{
		string(example): ":8084",
		strings.Replace(string(example), block, "\n", 1):                                    DefaultCadencePollerAddr,
		strings.Replace(string(example), block, "\n  http:\n    addr: \"\"\n", 1):           DefaultCadencePollerAddr,
		strings.Replace(string(example), block, "\n  http:\n    addr: 127.0.0.1:9184\n", 1): "127.0.0.1:9184",
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(path)
		if err != nil || cfg.CSCadencePoller.HTTP.Addr != want {
			t.Fatalf("the Cadence poller listens on %q, %v; want %q", cfg.CSCadencePoller.HTTP.Addr, err, want)
		}
	}
}
