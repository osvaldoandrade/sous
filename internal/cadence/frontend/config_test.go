package frontend

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/config"
)

// The client of the Cadence frontend is built when the configuration names
// its address, and not otherwise.
func TestTheClientIsBuiltWhenTheConfigurationNamesCadence(t *testing.T) {
	cfg := config.Config{}
	if client, err := NewFromConfig(cfg); err != nil || client != nil {
		t.Fatalf("without an address: %v, %v; want no client", client, err)
	}
	cfg.CSCadencePoller.Cadence.Addr = " "
	if client, err := NewFromConfig(cfg); err != nil || client != nil {
		t.Fatalf("with a blank address: %v, %v; want no client", client, err)
	}
	cfg.CSCadencePoller.Cadence.Addr = "cadence"
	client, err := NewFromConfig(cfg)
	if err != nil || client == nil {
		t.Fatalf("with an address: %v, %v", client, err)
	}
	_ = client.Close()

	cfg.CSCadencePoller.Cadence.TLS.Enabled = true
	client, err = NewFromConfig(cfg)
	if err != nil || client == nil {
		t.Fatalf("with TLS and the system's authorities: %v, %v", client, err)
	}
	_ = client.Close()

	notPEM := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(notPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.CSCadencePoller.Cadence.TLS.CAFile = notPEM
	if _, err := NewFromConfig(cfg); err == nil || !strings.Contains(err.Error(), "cs_cadence_poller.cadence.tls") {
		t.Fatalf("with a CA file that holds no certificate: %v", err)
	}
}
