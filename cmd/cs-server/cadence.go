package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/osvaldoandrade/sous/internal/cadence/frontend"
	"github.com/osvaldoandrade/sous/internal/config"
)

// newCadence builds the client of the Cadence frontend that
// cs_cadence_poller.cadence names, or none when it names no address. It
// connects on its first call.
func newCadence(cfg config.Config) (*frontend.Client, error) {
	settings := cfg.CSCadencePoller.Cadence
	if strings.TrimSpace(settings.Addr) == "" {
		return nil, nil
	}
	secure, err := cadenceTLS(settings.TLS)
	if err != nil {
		return nil, fmt.Errorf("cs_cadence_poller.cadence.tls: %w", err)
	}
	return frontend.New(frontend.Options{Addr: strings.TrimSpace(settings.Addr), Identity: settings.Identity, TLS: secure})
}

// cadenceTLS is the TLS of the connection to the frontend, or nil for a plain
// one.
func cadenceTLS(settings config.CadenceTLS) (*tls.Config, error) {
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
