// Package cefastest runs a stand-in for CefasDB inside a test process, for unit
// tests of the code that uses the storage. It keeps rows the way CefasDB v0.9.4
// does, including what is surprising about it, and can fail on demand. The
// same test suite runs against it and against a real CefasDB (`make
// test-stack`), which is what keeps it honest.
package cefastest

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/cespare/xxhash/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb/cefaspb"
)

// Fault is what Server.Inject makes a call do.
type Fault int

const (
	// None lets the call through.
	None Fault = iota
	// Refuse answers Unavailable without doing anything.
	Refuse
	// LoseAnswer does what was asked and then answers Unavailable.
	LoseAnswer
	// Misroute answers like a node that does not lead the shard of the row.
	// CefasDB uses the status of a condition that does not hold for it.
	Misroute
)

type attributes = map[string]*cefaspb.AttributeValue

type table struct {
	descriptor *cefaspb.TableDescriptor
	rows       map[string]attributes
}

// Server is the stand-in. Like CefasDB without its TTL reaper, it never removes
// expired rows.
type Server struct {
	cefaspb.UnimplementedCefasServer
	addr     string
	tokenURL string

	mu     sync.Mutex
	tables map[string]*table
	inject func(method string) Fault
	calls  map[string]int
	reject bool
	tokens int
	// reads counts the reads by the consistency they asked for.
	reads map[cefaspb.Consistency]int
	// lagging makes the reads that may lag behind find nothing.
	lagging bool
}

const token = "token-of-the-installation"

// Start runs the stand-in, and a token endpoint for it, until the test ends.
//
//nolint:contextcheck // the listener lives as long as the test, whatever context its caller has
func Start(t testing.TB) *Server {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &Server{addr: listener.Addr().String(), tables: map[string]*table{}, calls: map[string]int{}, reads: map[cefaspb.Consistency]int{}}
	server := grpc.NewServer(grpc.UnaryInterceptor(s.unary), grpc.StreamInterceptor(s.stream))
	cefaspb.RegisterCefasServer(server, s)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	tikti := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		s.tokens++
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": token, "expires_in": 600})
	}))
	t.Cleanup(tikti.Close)
	s.tokenURL = tikti.URL
	return s
}

// Config returns the settings that connect a store to the stand-in.
func (s *Server) Config() config.Config {
	var cfg config.Config
	settings := &cfg.Plugins.Persistence.CefasDB
	settings.Addr = s.addr
	settings.TokenURL = s.tokenURL
	settings.Credential = "tk_test"
	settings.TablePrefix = "sous"
	settings.TimeoutMS = 3000
	return cfg
}

// Inject decides the fault of every later call; nil removes it. Methods are
// named as in the protocol, e.g. "PutItem".
func (s *Server) Inject(fault func(method string) Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inject = fault
}

// Calls returns how often a method was called.
func (s *Server) Calls(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[method]
}

// Reads returns how many reads, GetItem and Query, asked for consistency.
func (s *Server) Reads(consistency cefaspb.Consistency) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads[consistency]
}

// Lag makes the reads that may lag behind, of consistency EVENTUAL, find
// nothing while lagging is set, as a replica that has not caught up with the
// writes yet.
func (s *Server) Lag(lagging bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lagging = lagging
}

// behind counts a read and reports whether it finds nothing, as one from a
// replica that lags behind. The caller holds the lock.
func (s *Server) behind(consistency cefaspb.Consistency) bool {
	s.reads[consistency]++
	return s.lagging && consistency == cefaspb.Consistency_CONSISTENCY_EVENTUAL
}

// RejectTokens makes the stand-in refuse every token, as CefasDB does when it
// trusts another Tikti.
func (s *Server) RejectTokens(reject bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reject = reject
}

// TokenRequests returns how many tokens were requested.
func (s *Server) TokenRequests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tokens
}

// SetTTLAttribute changes the description of a table.
func (s *Server) SetTTLAttribute(name, attribute string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tables[name].descriptor.TtlAttribute = attribute
}

// admit counts a call and returns its fault.
func (s *Server) admit(ctx context.Context, fullMethod string) (Fault, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	method := fullMethod[strings.LastIndex(fullMethod, "/")+1:]
	s.mu.Lock()
	defer s.mu.Unlock()
	if got := md.Get("authorization"); s.reject || len(got) != 1 || got[0] != "Bearer "+token {
		return None, status.Error(codes.Unauthenticated, "invalid bearer token")
	}
	s.calls[method]++
	if s.inject == nil {
		return None, nil
	}
	return s.inject(method), nil
}

var errInjected = status.Error(codes.Unavailable, "injected fault")

func (s *Server) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	fault, err := s.admit(ctx, info.FullMethod)
	if err != nil {
		return nil, err
	}
	switch fault {
	case Refuse:
		return nil, errInjected
	case Misroute:
		return nil, status.Error(codes.FailedPrecondition, "cefas: not leader; retry at http://other")
	case LoseAnswer:
		_, _ = handler(ctx, req)
		return nil, errInjected
	default:
		return handler(ctx, req)
	}
}

func (s *Server) stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	fault, err := s.admit(stream.Context(), info.FullMethod)
	if err != nil {
		return err
	}
	if fault != None {
		return errInjected
	}
	return handler(srv, stream)
}

// CreateTable creates a table, which must not exist.
func (s *Server) CreateTable(_ context.Context, req *cefaspb.CreateTableRequest) (*cefaspb.CreateTableResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := req.GetDescriptor_().GetName()
	if _, ok := s.tables[name]; ok {
		return nil, status.Error(codes.AlreadyExists, "cefas: table already exists")
	}
	s.tables[name] = &table{descriptor: req.GetDescriptor_(), rows: map[string]attributes{}}
	return &cefaspb.CreateTableResponse{Descriptor_: req.GetDescriptor_()}, nil
}

// DescribeTable returns the descriptor of a table.
func (s *Server) DescribeTable(_ context.Context, req *cefaspb.DescribeTableRequest) (*cefaspb.DescribeTableResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(req.GetName())
	if err != nil {
		return nil, err
	}
	return &cefaspb.DescribeTableResponse{Descriptor_: t.descriptor}, nil
}

// PutItem stores an item where its condition holds.
func (s *Server) PutItem(_ context.Context, req *cefaspb.PutItemRequest) (*cefaspb.PutItemResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(req.GetTable())
	if err != nil {
		return nil, err
	}
	key := t.key(req.GetItem())
	ok, err := holds(req.GetCondition(), t.rows[key], req.GetBinds())
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "cefas/storage: condition failed")
	}
	t.rows[key] = req.GetItem()
	return &cefaspb.PutItemResponse{}, nil
}

// GetItem reads an item, expired or not.
func (s *Server) GetItem(_ context.Context, req *cefaspb.GetItemRequest) (*cefaspb.GetItemResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(req.GetTable())
	if err != nil {
		return nil, err
	}
	if s.behind(req.GetConsistency()) {
		return &cefaspb.GetItemResponse{}, nil
	}
	item, ok := t.rows[t.key(req.GetKey())]
	return &cefaspb.GetItemResponse{Found: ok, Item: item}, nil
}

// BatchWriteItem applies puts and deletes without conditions.
func (s *Server) BatchWriteItem(_ context.Context, req *cefaspb.BatchWriteItemRequest) (*cefaspb.BatchWriteItemResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(req.GetTable())
	if err != nil {
		return nil, err
	}
	for _, op := range req.GetOps() {
		switch op.GetKind() {
		case cefaspb.BatchWriteOp_KIND_PUT:
			t.rows[t.key(op.GetItem())] = op.GetItem()
		case cefaspb.BatchWriteOp_KIND_DELETE:
			delete(t.rows, t.key(op.GetKey()))
		default:
			return nil, status.Error(codes.InvalidArgument, "unknown kind")
		}
	}
	return &cefaspb.BatchWriteItemResponse{}, nil
}

// Query streams the items of a partition within a range of sort keys, in
// their order, up to the limit.
func (s *Server) Query(req *cefaspb.QueryRequest, stream cefaspb.Cefas_QueryServer) error {
	items, err := s.query(req)
	if err != nil {
		return err
	}
	for _, item := range items {
		if err := stream.Send(&cefaspb.Item{Attributes: item}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) query(req *cefaspb.QueryRequest) ([]attributes, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(req.GetTable())
	if err != nil {
		return nil, err
	}
	if s.behind(req.GetConsistency()) {
		return nil, nil
	}
	partition := hash(req.GetPkValue().GetS())
	low, high := partition+req.GetSkLow().GetS(), partition+req.GetSkHigh().GetS()
	var keys []string
	for key := range t.rows {
		if key >= low && key < high {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	if limit := int(req.GetLimit()); limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	items := make([]attributes, len(keys))
	for i, key := range keys {
		items[i] = t.rows[key]
	}
	return items, nil
}

func (s *Server) table(name string) (*table, error) {
	t, ok := s.tables[name]
	if !ok {
		return nil, status.Error(codes.NotFound, "cefas: table not found")
	}
	return t, nil
}

// key is where CefasDB stores a row: a 64-bit hash of the partition key and
// the sort key, with nothing that tells colliding partition keys apart.
func (t *table) key(item attributes) string {
	ks := t.descriptor.GetKeySchema()
	return hash(item[ks.GetPk()].GetS()) + item[ks.GetSk()].GetS()
}

func hash(partition string) string {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], xxhash.Sum64String(partition))
	return string(b[:])
}

// holds evaluates the part of CefasDB's condition language that Sous uses: OR
// of attribute_not_exists and of comparisons with a bound value. A comparison
// with a missing attribute is false, and values compare as text.
func holds(condition string, item attributes, binds attributes) (bool, error) {
	if condition == "" {
		return true, nil
	}
	for _, term := range strings.Split(condition, " OR ") {
		if name, ok := strings.CutPrefix(term, "attribute_not_exists("); ok {
			if _, exists := item[strings.TrimSuffix(name, ")")]; !exists {
				return true, nil
			}
			continue
		}
		parts := strings.Fields(term)
		if len(parts) != 3 {
			return false, status.Errorf(codes.InvalidArgument, "cefastest does not know the condition %q", term)
		}
		bound, ok := binds[strings.TrimPrefix(parts[2], ":")]
		if !ok {
			return false, status.Errorf(codes.Internal, "bind variable %s not provided", parts[2])
		}
		stored, exists := item[parts[0]]
		if !exists {
			continue
		}
		order := strings.Compare(stored.GetS(), bound.GetS())
		switch parts[1] {
		case "=":
			ok = order == 0
		case "<=":
			ok = order <= 0
		default:
			return false, status.Errorf(codes.InvalidArgument, "cefastest does not know the operator %q", parts[1])
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
}
