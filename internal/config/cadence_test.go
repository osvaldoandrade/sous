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
