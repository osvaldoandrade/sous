package control

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
)

// crossedStore is the real storage with a step of the test's after each read
// of a schedule, a subscription or a worker binding by its name: the moment
// between what a request reads and what it writes, where another request
// crosses it.
type crossedStore struct {
	*cefasdb.Store
	afterRead func()
}

func (s *crossedStore) GetSchedule(ctx context.Context, tenant, namespace, name string) (domain.Schedule, error) {
	rec, err := s.Store.GetSchedule(ctx, tenant, namespace, name)
	s.afterRead()
	return rec, err
}

func (s *crossedStore) GetSubscriptionBinding(ctx context.Context, tenant, namespace, name string) (domain.Subscription, error) {
	rec, err := s.Store.GetSubscriptionBinding(ctx, tenant, namespace, name)
	s.afterRead()
	return rec, err
}

func (s *crossedStore) GetWorkerBinding(ctx context.Context, tenant, namespace, name string) (domain.WorkerBinding, error) {
	rec, err := s.Store.GetWorkerBinding(ctx, tenant, namespace, name)
	s.afterRead()
	return rec, err
}

// meeting returns a step that holds the first n reads until all n were made,
// and lets the later ones through: n requests go on together, each having
// read what was stored before any of them wrote.
func meeting(n int32) func() {
	var (
		arrived sync.WaitGroup
		reads   atomic.Int32
	)
	arrived.Add(int(n))
	return func() {
		if reads.Add(1) > n {
			return
		}
		arrived.Done()
		arrived.Wait()
	}
}

// afterTheFirst returns a step that runs cross after the first read and
// nothing after the others: the request that made the read is crossed once.
func afterTheFirst(cross func()) func() {
	var once sync.Once
	return func() { once.Do(cross) }
}

// newStorage returns the real storage driver on a stand-in for CefasDB, for
// tests of behavior that spans several writes.
func newStorage(t *testing.T) *cefasdb.Store {
	t.Helper()
	return openStorage(t, cefastest.Start(t).Config())
}

func openStorage(t *testing.T, cfg config.Config) *cefasdb.Store {
	t.Helper()
	store, err := cefasdb.Open(cfg)
	if err != nil {
		t.Fatalf("open the storage: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Ping(context.Background()); err != nil {
		t.Fatalf("ping the storage: %v", err)
	}
	return store
}

// adminCalls returns the call that sends a request to a control plane on
// store, as an administrator of t_abc123. The path is one under nsPath.
func adminCalls(store persistence.Provider) func(method, path, body string) *httptest.ResponseRecorder {
	admin := authz.Principal{Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}}
	router := newControlServer(store, &testutil.FakeMessaging{}).router(oneToken{token: "t", principal: admin})
	return func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, nsPath+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer t")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
}
