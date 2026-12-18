package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
)

func sha(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// openStorage returns the real storage driver on a stand-in for CefasDB.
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
