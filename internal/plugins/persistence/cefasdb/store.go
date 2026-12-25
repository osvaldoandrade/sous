// Package cefasdb is the persistence driver for CefasDB, the database of Sous.
package cefasdb

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

const (
	setting = "plugins.persistence.cefasdb"

	// The largest limits whose content fits one row of CefasDB. JSON can
	// make a result six times longer.
	maxResultLimit = 512 << 10
	maxLogLimit    = 3 << 20
)

// prefixPattern keeps table names valid inside a Tikti scope.
var prefixPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

// Store implements persistence.Provider on CefasDB.
//
// Records are independent rows. What has to appear at once is one row, written
// last and on a condition: a version after its bundle, an alias after its
// version, the final state of an activation only over a running one. A process
// that stops in between leaves rows that nothing refers to, and repeating the
// operation completes it. A version appears only for the function its publish
// found: it is written staged, which no read sees, and confirmed by a second
// conditional write once the function was read again.
type Store struct {
	db     *client
	limits limits.Limits
	logger *observability.Logger
}

var _ persistence.Provider = (*Store)(nil)

// NewFromConfig builds the store. It does not contact CefasDB: the services
// report themselves ready only once Ping succeeds.
func NewFromConfig(cfg config.Config) (persistence.Provider, error) {
	s, err := Open(cfg)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Open is NewFromConfig with the concrete type.
func Open(cfg config.Config) (*Store, error) {
	settings := cfg.Plugins.Persistence.CefasDB
	addr := strings.TrimSpace(settings.Addr)
	if err := checkNames(addr, settings.TokenURL, settings.TablePrefix); err != nil {
		return nil, err
	}
	credential, err := tikti.ReadCredential(setting, settings.Credential, settings.CredentialFile)
	if err != nil {
		return nil, err
	}
	caps, err := storableLimits(&cfg)
	if err != nil {
		return nil, err
	}
	security, err := transportSecurity(settings.TLS.Enabled, settings.TLS.CAFile)
	if err != nil {
		return nil, err
	}
	timeout := time.Duration(settings.TimeoutMS) * time.Millisecond
	conn, err := dial(addr, security, timeout)
	if err != nil {
		return nil, fmt.Errorf("%s.addr: %w", setting, err)
	}
	return &Store{
		db:     newClient(conn, settings.TokenURL, credential, settings.TablePrefix, timeout),
		limits: caps,
		logger: observability.NewLogger("cefasdb"),
	}, nil
}

// checkNames checks the settings that say where CefasDB, its tokens and the
// tables of this installation are.
func checkNames(addr, tokenURL, prefix string) error {
	if addr == "" {
		return errors.New(setting + ".addr is required")
	}
	if strings.TrimSpace(tokenURL) == "" {
		return errors.New(setting + ".token_url is required")
	}
	if !prefixPattern.MatchString(prefix) {
		return fmt.Errorf("%s.table_prefix %q must match %s", setting, prefix, prefixPattern)
	}
	return nil
}

// storableLimits returns the limits of the installation, refusing those whose
// content would not fit the rows that store it.
func storableLimits(cfg *config.Config) (limits.Limits, error) {
	caps := limits.FromConfig(cfg)
	if caps.MaxResultBytes > maxResultLimit {
		return limits.Limits{}, fmt.Errorf("cs_invoker_pool.limits.max_result_bytes is %d; results are stored in one record, which allows %d", caps.MaxResultBytes, maxResultLimit)
	}
	if caps.MaxLogBytes > maxLogLimit {
		return limits.Limits{}, fmt.Errorf("cs_invoker_pool.limits.max_log_bytes is %d; the storage allows %d", caps.MaxLogBytes, maxLogLimit)
	}
	return caps, nil
}

// dial returns a connection to CefasDB. It does not contact it.
func dial(addr string, security credentials.TransportCredentials, timeout time.Duration) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(security),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageBytes), grpc.MaxCallSendMsgSize(maxMessageBytes)),
		// Reconnect soon after an outage. The default waits up to 2 minutes.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: timeout,
		}),
		// Detects a server that vanished without closing the connection. A
		// gRPC server disconnects clients that ping more often than this.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 5 * time.Minute, Timeout: 10 * time.Second}),
	)
}

// transportSecurity returns the credentials of the connection: plain text, or
// TLS with the system's authorities or those of caFile.
func transportSecurity(enabled bool, caFile string) (credentials.TransportCredentials, error) {
	if !enabled {
		if caFile != "" {
			return nil, errors.New(setting + ".tls.ca_file needs tls.enabled")
		}
		return insecure.NewCredentials(), nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pem, err := os.ReadFile(caFile) //nolint:gosec // G304: the path is the operator's configuration, not a request's
		if err != nil {
			return nil, fmt.Errorf("read %s.tls.ca_file: %w", setting, err)
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New(setting + ".tls.ca_file holds no PEM certificate")
		}
	}
	return credentials.NewTLS(cfg), nil
}

// Close closes the connection to CefasDB.
func (s *Store) Close() error { return s.db.conn.Close() }

// Ping reads a row that never exists from every table. That takes a token
// CefasDB accepts, the tables, and access to them.
func (s *Store) Ping(ctx context.Context) error {
	for table := range tableNames {
		if _, _, err := s.db.get(ctx, newPartition(table, "ping").row("ping")); err != nil {
			return failure(cserrors.CSStorageUnavailable, "CefasDB is not ready", err)
		}
	}
	return nil
}
