package cefasdb

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb/cefaspb"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
)

// A version, once confirmed, and its bundle never change: they are read from
// whichever replica answers, and again from the leader only when that one
// has not caught up yet, or has the version only staged. Everything else is
// read from the leader.
func TestImmutableRowsAreReadFromAnyReplica(t *testing.T) {
	ctx := context.Background()
	server := cefastest.Start(t)
	s := openStore(t, server.Config())
	check(t, s.CreateFunction(ctx, domain.Function{Tenant: "acme", Namespace: "shop", Name: "pay"}))
	code := []byte("export default function(){}")
	err := s.PublishVersion(ctx, persistence.Publication{
		Tenant: "acme", Namespace: "shop", Function: "pay", DraftID: "d1", Alias: "prod",
		Version: domain.Version{Version: 1, SHA256: digest(code)}, Bundle: code, SBOM: []byte("{}"),
	})
	if err != nil {
		t.Fatal(err)
	}
	reads := func() (strong, eventual int) {
		return server.Reads(cefaspb.Consistency_CONSISTENCY_STRONG), server.Reads(cefaspb.Consistency_CONSISTENCY_EVENTUAL)
	}
	readBoth := func() {
		t.Helper()
		if v, err := s.GetVersion(ctx, "acme", "shop", "pay", 1); err != nil || v.SHA256 != digest(code) {
			t.Fatalf("GetVersion = %+v, %v", v, err)
		}
		if raw, err := s.GetBundle(ctx, "acme", "shop", "pay", digest(code)); err != nil || string(raw) != string(code) {
			t.Fatalf("GetBundle = %q, %v", raw, err)
		}
	}

	strong, eventual := reads()
	readBoth()
	if s2, e2 := reads(); s2 != strong || e2 != eventual+2 {
		t.Fatalf("a version and a bundle took %d strong and %d eventual reads, want 0 and 2", s2-strong, e2-eventual)
	}
	server.Lag(true)
	strong, eventual = reads()
	readBoth()
	if s2, e2 := reads(); s2 != strong+2 || e2 != eventual+2 {
		t.Fatalf("with a replica behind: %d strong and %d eventual reads, want 2 and 2", s2-strong, e2-eventual)
	}
	strong, eventual = reads()
	if alias, err := s.GetAlias(ctx, "acme", "shop", "pay", "prod"); err != nil || alias.Version != 1 {
		t.Fatalf("GetAlias = %+v, %v", alias, err)
	}
	if s2, e2 := reads(); s2 != strong+1 || e2 != eventual {
		t.Fatalf("an alias took %d strong and %d eventual reads, want 1 and 0", s2-strong, e2-eventual)
	}
	if _, err := s.GetVersion(ctx, "acme", "shop", "pay", 2); !errors.Is(err, persistence.ErrNotFound) {
		t.Fatalf("a version that does not exist: %v", err)
	}

	// A replica that has a version only staged, as a publish writes it
	// before it checks its function, sends the read to the leader.
	server.Lag(false)
	staged := row{key: functionPartition("acme", "shop", "pay").row(versionRow, number(3)), doc: []byte(`{"version":3}`), attrs: map[string]string{attrStaged: stagedMark}}
	check(t, wantTrue(s.db.put(ctx, staged, condition{})))
	strong, eventual = reads()
	if _, err := s.GetVersion(ctx, "acme", "shop", "pay", 3); !errors.Is(err, persistence.ErrNotFound) {
		t.Fatalf("a version only staged: %v", err)
	}
	if s2, e2 := reads(); s2 != strong+1 || e2 != eventual+1 {
		t.Fatalf("a version only staged took %d strong and %d eventual reads, want 1 and 1", s2-strong, e2-eventual)
	}
}
