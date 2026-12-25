package frontend

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/osvaldoandrade/sous/internal/config"
)

// NewFromConfig returns the client of the Cadence frontend that
// cs_cadence_poller.cadence of cfg names, or nil when it names no address:
// the installation has no Cadence. It connects on its first call. The server
// builds it for its roles, and cs fn test --stack for the functions it runs.
func NewFromConfig(cfg config.Config) (*Client, error) {
	settings := cfg.CSCadencePoller.Cadence
	if strings.TrimSpace(settings.Addr) == "" {
		return nil, nil
	}
	secure, err := tlsOf(settings.TLS)
	if err != nil {
		return nil, fmt.Errorf("cs_cadence_poller.cadence.tls: %w", err)
	}
	return New(Options{Addr: strings.TrimSpace(settings.Addr), Identity: settings.Identity, TLS: secure})
}

// tlsOf is the TLS of the connection to the frontend that settings say, or
// nil for a plain one.
func tlsOf(settings config.CadenceTLS) (*tls.Config, error) {
	if !settings.Enabled {
		return nil, nil
	}
	secure := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: settings.ServerName}
	if settings.CAFile != "" {
		pem, err := os.ReadFile(settings.CAFile)
		if err != nil {
			return nil, err
		}
		secure.RootCAs = x509.NewCertPool()
		if !secure.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("ca_file holds no certificate")
		}
	}
	if settings.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(settings.CertFile, settings.KeyFile)
		if err != nil {
			return nil, err
		}
		secure.Certificates = []tls.Certificate{cert}
	}
	return secure, nil
}
