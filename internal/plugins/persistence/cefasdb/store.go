// Package cefasdb is the persistence driver for CefasDB, the database of Sous.
package cefasdb

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb/cefaspb"
	"github.com/osvaldoandrade/sous/internal/plugins/registry"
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
// operation completes it.
type Store struct {
	db     *client
	limits limits.Limits
	logger *observability.Logger
}

var _ persistence.Provider = (*Store)(nil)

func init() {
	registry.RegisterPersistence("cefasdb", NewFromConfig)
}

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
	if addr == "" {
		return nil, errors.New(setting + ".addr is required")
	}
	if strings.TrimSpace(settings.TokenURL) == "" {
		return nil, errors.New(setting + ".token_url is required")
	}
	if !prefixPattern.MatchString(settings.TablePrefix) {
		return nil, fmt.Errorf("%s.table_prefix %q must match %s", setting, settings.TablePrefix, prefixPattern)
	}
	credential, err := tikti.ReadCredential(setting, settings.Credential, settings.CredentialFile)
	if err != nil {
		return nil, err
	}
	caps := limits.FromConfig(&cfg)
	if caps.MaxResultBytes > maxResultLimit {
		return nil, fmt.Errorf("cs_invoker_pool.limits.max_result_bytes is %d; results are stored in one record, which allows %d", caps.MaxResultBytes, maxResultLimit)
	}
	if caps.MaxLogBytes > maxLogLimit {
		return nil, fmt.Errorf("cs_invoker_pool.limits.max_log_bytes is %d; the storage allows %d", caps.MaxLogBytes, maxLogLimit)
	}
	security, err := transportSecurity(settings.TLS.Enabled, settings.TLS.CAFile)
	if err != nil {
		return nil, err
	}
	timeout := time.Duration(settings.TimeoutMS) * time.Millisecond
	conn, err := grpc.NewClient(addr,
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
	if err != nil {
		return nil, fmt.Errorf("%s.addr: %w", setting, err)
	}
	return &Store{
		db: &client{
			rpc:  cefaspb.NewCefasClient(conn),
			conn: conn,
			key: &tikti.APIKey{
				TokenURL:   settings.TokenURL,
				Client:     tikti.NewHTTPClient(2),
				Now:        time.Now,
				Credential: func(context.Context) (string, error) { return credential, nil },
			},
			prefix:   settings.TablePrefix,
			timeout:  timeout,
			now:      time.Now,
			creating: make(chan struct{}, 1),
		},
		limits: caps,
		logger: observability.NewLogger("cefasdb"),
	}, nil
}

func transportSecurity(enabled bool, caFile string) (credentials.TransportCredentials, error) {
	if !enabled {
		if caFile != "" {
			return nil, errors.New(setting + ".tls.ca_file needs tls.enabled")
		}
		return insecure.NewCredentials(), nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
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

// failure turns an error of the client into the one Sous reports. Errors that
// already carry a code, such as those of the token, keep it.
func failure(code cserrors.Code, what string, err error) error {
	if err == nil {
		return nil
	}
	var cserr *cserrors.CSError
	if errors.As(err, &cserr) {
		return err
	}
	var refused *tikti.RefusedError
	if errors.As(err, &refused) {
		return cserrors.Wrap(cserrors.CSStorageUnavailable, what+": Tikti refused the CefasDB credential", err)
	}
	switch status.Code(err) {
	case codes.Unauthenticated, codes.PermissionDenied:
		return cserrors.Wrap(cserrors.CSStorageUnavailable, what+": CefasDB refused the credential of this installation", err)
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted, codes.Canceled:
		return cserrors.Wrap(cserrors.CSStorageUnavailable, what, err)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return cserrors.Wrap(cserrors.CSStorageUnavailable, what, err)
	}
	return cserrors.Wrap(code, what, err)
}

func readFailure(what string, err error) error {
	return failure(cserrors.CSStorageReadFailed, "failed to read "+what, err)
}

func writeFailure(what string, err error) error {
	return failure(cserrors.CSStorageWriteFailed, "failed to write "+what, err)
}

// putJSON stores a record unconditionally.
func (s *Store) putJSON(ctx context.Context, what string, key rowKey, value any, ttl time.Duration) error {
	doc, err := json.Marshal(value)
	if err != nil {
		return cserrors.Wrap(cserrors.CSInternal, "failed to encode "+what, err)
	}
	_, err = s.db.put(ctx, row{key: key, doc: doc, expires: s.db.expiry(ttl)}, condition{})
	return writeFailure(what, err)
}

// getJSON reads a record into value and returns its row. A missing one is
// persistence.NotFound(what).
func (s *Store) getJSON(ctx context.Context, what string, key rowKey, value any) (row, error) {
	r, found, err := s.db.get(ctx, key)
	if err != nil {
		return row{}, readFailure(what, err)
	}
	if !found {
		return row{}, persistence.NotFound(what)
	}
	if err := json.Unmarshal(r.doc, value); err != nil {
		return row{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode "+what, err)
	}
	return r, nil
}

// removeRecord deletes the record at key and the rows of extra, which belong to
// it. A record that is not there is persistence.NotFound(what). Two deletes of
// one record at the same time may both succeed.
func (s *Store) removeRecord(ctx context.Context, what string, key rowKey, extra ...rowKey) error {
	_, found, err := s.db.get(ctx, key)
	if err != nil {
		return readFailure(what, err)
	}
	if !found {
		return persistence.NotFound(what)
	}
	return writeFailure(what, s.db.remove(ctx, append([]rowKey{key}, extra...)...))
}

// listJSON reads the records whose names start with parts. One that cannot be
// decoded is reported and left out, so that it does not take the others down.
func listJSON[T any](ctx context.Context, s *Store, what string, p partition, parts ...string) ([]T, error) {
	low, high := p.under(parts...)
	rows, err := s.db.list(ctx, p, low, high, 0)
	if err != nil {
		return nil, readFailure(what, err)
	}
	out := make([]T, 0, len(rows))
	for _, r := range rows {
		var value T
		if err := json.Unmarshal(r.doc, &value); err != nil {
			s.logger.Warn(ctx, fmt.Sprintf("skipped an unreadable record of %s at %s: %v", what, r.key.sort, err))
			continue
		}
		out = append(out, value)
	}
	return out, nil
}
