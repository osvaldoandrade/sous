package invoker

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
)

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
