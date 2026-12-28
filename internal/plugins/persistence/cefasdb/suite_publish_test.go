package cefasdb

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// A publish found its function live, and then writes what the version is
// made of, one row after another. The delete of the function and the create
// of another under its name can come between two of those writes. The
// function created again must get nothing of that publish: no version, no
// alias, and no number its own versions could meet.

// pay is the function pay of tenant as the suite creates it: with neither a
// creation time nor a generation.
func pay(tenant string) domain.Function {
	return domain.Function{Tenant: tenant, Namespace: "default", Name: "pay"}
}

// recreate deletes the function pay of the tenant of next, as the first and
// the last step of a delete do, and creates next under the name.
func recreate(ctx context.Context, t *testing.T, s *Store, next domain.Function) {
	t.Helper()
	check(t, s.SoftDeleteFunction(ctx, next.Tenant, "default", "pay", 1))
	check(t, s.PurgeFunction(ctx, next.Tenant, "default", "pay"))
	check(t, s.CreateFunction(ctx, next))
}

// publicationOf is publication for the function rec, which the suite
// created otherwise than pay.
func publicationOf(rec domain.Function, draft string, version int64, bundle []byte, alias string) persistence.Publication {
	pub := publication(rec.Tenant, draft, version, bundle, alias)
	pub.Incarnation = rec.Incarnation()
	return pub
}

// nothingOf fails unless the function pay of tenant has, for every read, no
// version and no alias prod.
func nothingOf(ctx context.Context, t *testing.T, s *Store, tenant string, version int64) {
	t.Helper()
	missing := func(what string, got any, err error) {
		t.Helper()
		if !errors.Is(err, persistence.ErrNotFound) || codeOf(err) != cserrors.CSNotFound {
			t.Fatalf("%s: %+v, err = %v, want %s", what, got, err, cserrors.CSNotFound)
		}
	}
	v, err := s.GetVersion(ctx, tenant, "default", "pay", version)
	missing(fmt.Sprint("version ", version), v, err)
	sbom, err := s.GetSBOM(ctx, tenant, "default", "pay", version)
	missing(fmt.Sprint("the sbom of version ", version), string(sbom), err)
	latest, err := s.GetLatestVersion(ctx, tenant, "default", "pay")
	missing("the latest version", latest, err)
	if listed, _, err := s.ListVersions(ctx, tenant, "default", "pay", "", 10); err != nil || len(listed) != 0 {
		t.Fatalf("the versions are %+v, err = %v, want none", listed, err)
	}
	alias, err := s.GetAlias(ctx, tenant, "default", "pay", "prod")
	missing("the alias prod", alias, err)
	if aliases := must(s.ListAliases(ctx, tenant, "default", "pay")); len(aliases) != 0 {
		t.Fatalf("the aliases are %+v, want none", aliases)
	}
	missing("the delete of the alias prod", nil, s.DeleteAlias(ctx, tenant, "default", "pay", "prod"))
}

// A publish whose number is reserved, or whose version is written, after the
// function was deleted and created again stores nothing for the function
// created again, and fails as not found. The versions the function created
// again publishes have numbers of their own.
func testPublishCrossedByARecreate(t *testing.T, a, b *Store) {
	ctx := context.Background()
	for name, tt := range map[string]struct {
		// written says that the publish reserved its number before the
		// delete, which then comes right before it writes the version.
		written bool
		again   func(tenant string) domain.Function
	}{
		"the number is reserved after them": {
			again: func(tenant string) domain.Function { f := pay(tenant); f.CreatedAtMS = 2; return f },
		},
		"the version is written after them": {
			written: true,
			again:   func(tenant string) domain.Function { f := pay(tenant); f.CreatedAtMS = 2; return f },
		},
		"the function is created again in the same millisecond": {
			written: true,
			again:   func(tenant string) domain.Function { f := pay(tenant); f.Generation = "g2"; return f },
		},
	} {
		t.Run(name, func(t *testing.T) {
			tenant := newTenant()
			check(t, a.CreateFunction(ctx, pay(tenant)))
			again := tt.again(tenant)
			var (
				n   int64
				err error
			)
			if tt.written {
				n = must(a.ReserveVersion(ctx, tenant, "default", "pay", "d1"))
				version := functionPartition(tenant, "default", "pay").row(versionRow, number(n))
				publishing := crossed(a, &crossing{key: version, do: func() { recreate(ctx, t, b, again) }})
				err = publishing.PublishVersion(ctx, publication(tenant, "d1", n, []byte("old"), "prod"))
			} else {
				recreate(ctx, t, b, again)
				n = must(a.ReserveVersion(ctx, tenant, "default", "pay", "d1"))
				err = a.PublishVersion(ctx, publication(tenant, "d1", n, []byte("old"), "prod"))
			}
			nothingOf(ctx, t, b, tenant, n)
			wantNotFound(t, err)

			// The function created again goes on from the number the
			// publish took, and lists its own versions alone.
			own := must(b.ReserveVersion(ctx, tenant, "default", "pay", "d2"))
			if own <= n {
				t.Fatalf("the function created again got version %d, which is not after %d", own, n)
			}
			check(t, b.PublishVersion(ctx, publicationOf(again, "d2", own, []byte("new"), "prod")))
			listed, _ := must2(b.ListVersions(ctx, tenant, "default", "pay", "", 10))
			if len(listed) != 1 || listed[0].Version != own {
				t.Fatalf("the function created again lists %+v, want version %d alone", listed, own)
			}
			if latest := must(b.GetLatestVersion(ctx, tenant, "default", "pay")); latest.Version != own {
				t.Fatalf("latest = %d, want %d", latest.Version, own)
			}
			if prod := must(b.ResolveVersion(ctx, tenant, "default", "pay", "prod", 0)); prod != own {
				t.Fatalf("prod = %d, want %d", prod, own)
			}
		})
	}
}

// The alias a publish moves, moved after the function was deleted and
// created again, is left as the function created again has it: absent, or
// pointing at a version of its own.
func testAliasMoveCrossedByARecreate(t *testing.T, a, b *Store) {
	ctx := context.Background()
	for name, tt := range map[string]struct {
		// had says that the deleted function had the alias, moved has the
		// function created again point it at a version of its own.
		had, moved bool
	}{
		"an alias the deleted function had":   {had: true},
		"an alias both functions had":         {had: true, moved: true},
		"an alias neither function had":       {},
		"an alias the new function alone has": {moved: true},
	} {
		t.Run(name, func(t *testing.T) {
			tenant := newTenant()
			check(t, a.CreateFunction(ctx, pay(tenant)))
			if tt.had {
				first := must(a.ReserveVersion(ctx, tenant, "default", "pay", "d1"))
				check(t, a.PublishVersion(ctx, publication(tenant, "d1", first, []byte("first"), "prod")))
			}
			n := must(a.ReserveVersion(ctx, tenant, "default", "pay", "d2"))
			again := pay(tenant)
			again.CreatedAtMS = 2
			var own int64
			alias := functionPartition(tenant, "default", "pay").row(aliasRow, "prod")
			moving := crossed(a, &crossing{key: alias, do: func() {
				recreate(ctx, t, b, again)
				if tt.moved {
					own = must(b.ReserveVersion(ctx, tenant, "default", "pay", "d3"))
					check(t, b.PublishVersion(ctx, publicationOf(again, "d3", own, []byte("own"), "prod")))
				}
			}})
			// The publish may have taken effect before the delete, which
			// removed it then, or not at all: either is an answer.
			if err := moving.PublishVersion(ctx, publication(tenant, "d2", n, []byte("second"), "prod")); err != nil {
				wantNotFound(t, err)
			}
			if !tt.moved {
				nothingOf(ctx, t, b, tenant, n)
				return
			}
			if prod := must(b.ResolveVersion(ctx, tenant, "default", "pay", "prod", 0)); prod != own {
				t.Fatalf("prod = %d, want %d, the version of the function created again", prod, own)
			}
			listed, _ := must2(b.ListVersions(ctx, tenant, "default", "pay", "", 10))
			if len(listed) != 1 || listed[0].Version != own {
				t.Fatalf("the function created again lists %+v, want version %d alone", listed, own)
			}
		})
	}
}

// The mark that a publish consumed its draft, written after the delete of
// the function removed the draft, does not bring the draft back for the
// function created again. A mark that another attempt of the publish wrote
// first is kept.
func testDraftMarkCrossedByARecreate(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	check(t, a.CreateFunction(ctx, pay(tenant)))
	check(t, a.PutDraft(ctx, tenant, "default", "pay", pay(tenant).Incarnation(), domain.Draft{DraftID: "d1", SHA256: "x", Files: map[string]string{"function.js": "YQ=="}}, time.Hour))
	again := pay(tenant)
	again.CreatedAtMS = 2
	// The mark is written with an expiry, as a put that frees a row is.
	draft := functionPartition(tenant, "default", "pay").row(draftRow, "d1")
	marking := crossed(a, &crossing{key: draft, frees: true, do: func() { recreate(ctx, t, b, again) }})
	marked := marking.MarkDraftConsumed(ctx, tenant, "default", "pay", "d1", time.Hour)
	_, err := b.GetDraft(ctx, tenant, "default", "pay", "d1")
	wantNotFound(t, err)
	wantNotFound(t, marked)

	check(t, a.PutDraft(ctx, tenant, "default", "pay", again.Incarnation(), domain.Draft{DraftID: "d2", SHA256: "x", Files: map[string]string{"function.js": "YQ=="}}, time.Hour))
	draft = functionPartition(tenant, "default", "pay").row(draftRow, "d2")
	twice := crossed(a, &crossing{key: draft, frees: true, do: func() {
		check(t, b.MarkDraftConsumed(ctx, tenant, "default", "pay", "d2", time.Hour))
	}})
	check(t, twice.MarkDraftConsumed(ctx, tenant, "default", "pay", "d2", time.Hour))
	if got := must(b.GetDraft(ctx, tenant, "default", "pay", "d2")); !got.Consumed {
		t.Fatalf("the draft marked by two attempts is %+v, not consumed", got)
	}
}

// An alias pointed at a version by a request that found the function before
// it was deleted, and created again or not, is not set: the function created
// again keeps the alias as it has it, absent or pointing at a version of its
// own, and the request fails as not found.
func testAliasSetCrossedByARecreate(t *testing.T, a, b *Store) {
	ctx := context.Background()
	for name, tt := range map[string]struct {
		// had says that the deleted function had the alias, moved has the
		// function created again point it at a version of its own.
		had, moved bool
		// late has the delete and the create come before the request reads
		// anything, and not right before its first write of the alias.
		late bool
		// marked has the delete stop at its first step.
		marked bool
	}{
		"an alias the deleted function had":    {had: true, late: true},
		"an alias both functions had":          {had: true, moved: true, late: true},
		"an alias neither function had":        {},
		"an alias neither had, found late":     {late: true},
		"an alias the new function alone has":  {moved: true},
		"a function whose delete has started":  {marked: true},
		"a function whose delete has finished": {marked: true, late: true},
	} {
		t.Run(name, func(t *testing.T) {
			tenant := newTenant()
			check(t, a.CreateFunction(ctx, pay(tenant)))
			var alias string
			if tt.had {
				alias = "prod"
			}
			n := must(a.ReserveVersion(ctx, tenant, "default", "pay", "d1"))
			check(t, a.PublishVersion(ctx, publication(tenant, "d1", n, []byte("old"), alias)))
			again := pay(tenant)
			again.Generation = "g2"
			var own int64
			cross := func() {
				if tt.marked {
					check(t, b.SoftDeleteFunction(ctx, tenant, "default", "pay", 1))
					if tt.late {
						check(t, b.PurgeFunction(ctx, tenant, "default", "pay"))
					}
					return
				}
				recreate(ctx, t, b, again)
				if tt.moved {
					own = must(b.ReserveVersion(ctx, tenant, "default", "pay", "d2"))
					check(t, b.PublishVersion(ctx, publicationOf(again, "d2", own, []byte("own"), "prod")))
				}
			}
			setting := a
			if tt.late {
				cross()
			} else {
				setting = crossed(a, &crossing{key: functionPartition(tenant, "default", "pay").row(aliasRow, "prod"), do: cross})
			}
			err := setting.SetAlias(ctx, tenant, "default", "pay", pay(tenant).Incarnation(), "prod", n)
			switch {
			case tt.moved:
				if prod := must(b.ResolveVersion(ctx, tenant, "default", "pay", "prod", 0)); prod != own {
					t.Fatalf("prod = %d, want %d, the version of the function created again", prod, own)
				}
			case tt.marked && !tt.late:
				_, err := b.GetAlias(ctx, tenant, "default", "pay", "prod")
				wantNotFound(t, err)
			default:
				nothingOf(ctx, t, b, tenant, n)
			}
			wantNotFound(t, err)
			if tt.marked || tt.moved {
				return
			}
			// What the refused request left does not keep the function
			// created again from setting the alias.
			own = must(b.ReserveVersion(ctx, tenant, "default", "pay", "d2"))
			check(t, b.PublishVersion(ctx, publicationOf(again, "d2", own, []byte("own"), "")))
			check(t, b.SetAlias(ctx, tenant, "default", "pay", again.Incarnation(), "prod", own))
			if prod := must(b.ResolveVersion(ctx, tenant, "default", "pay", "prod", 0)); prod != own {
				t.Fatalf("prod = %d, want %d", prod, own)
			}
		})
	}
}

// An alias that is moved when the delete and the create come after the
// request checked the function stays as they left it: absent.
func testAliasSetConfirmedAfterARecreate(t *testing.T, a, b *Store) {
	ctx := context.Background()
	for name, had := range map[string]bool{"an alias that was there": true, "an alias that was not": false} {
		t.Run(name, func(t *testing.T) {
			tenant := newTenant()
			check(t, a.CreateFunction(ctx, pay(tenant)))
			var alias string
			if had {
				alias = "prod"
			}
			n := must(a.ReserveVersion(ctx, tenant, "default", "pay", "d1"))
			check(t, a.PublishVersion(ctx, publication(tenant, "d1", n, []byte("old"), alias)))
			again := pay(tenant)
			again.Generation = "g2"
			setting := confirmedAfter(a, functionPartition(tenant, "default", "pay").row(aliasRow, "prod"), func() { recreate(ctx, t, b, again) })
			// The alias may have been set before the delete, which removed
			// it then, or not at all: either is an answer.
			if err := setting.SetAlias(ctx, tenant, "default", "pay", pay(tenant).Incarnation(), "prod", n); err != nil {
				wantNotFound(t, err)
			}
			nothingOf(ctx, t, b, tenant, n)
		})
	}
}

// A draft uploaded for a function that was deleted and created again, before
// the draft is stored or while it is, is no draft of the function created
// again, and the upload fails as not found.
func testDraftStoredAcrossARecreate(t *testing.T, a, b *Store) {
	ctx := context.Background()
	for name, crossing := range map[string]func(s *Store, key rowKey, do func()) *Store{
		"before the upload": func(s *Store, _ rowKey, do func()) *Store { do(); return s },
		"before the draft": func(s *Store, key rowKey, do func()) *Store {
			return crossed(s, &crossing{key: key, frees: true, do: do})
		},
		"before it is there to see": confirmedAfter,
	} {
		t.Run(name, func(t *testing.T) {
			tenant := newTenant()
			check(t, a.CreateFunction(ctx, pay(tenant)))
			again := pay(tenant)
			again.Generation = "g2"
			draft := domain.Draft{DraftID: "d1", SHA256: "x", Files: map[string]string{"function.js": "YQ=="}}
			storing := crossing(a, functionPartition(tenant, "default", "pay").row(draftRow, "d1"), func() { recreate(ctx, t, b, again) })
			stored := storing.PutDraft(ctx, tenant, "default", "pay", pay(tenant).Incarnation(), draft, time.Hour)
			_, err := b.GetDraft(ctx, tenant, "default", "pay", "d1")
			wantNotFound(t, err)
			wantNotFound(t, b.MarkDraftConsumed(ctx, tenant, "default", "pay", "d1", time.Hour))
			wantNotFound(t, stored)

			draft.DraftID = "d2"
			check(t, b.PutDraft(ctx, tenant, "default", "pay", again.Incarnation(), draft, time.Hour))
			if got := must(a.GetDraft(ctx, tenant, "default", "pay", "d2")); len(got.Files) != 1 {
				t.Fatalf("the draft of the function created again is %+v", got)
			}
		})
	}
}
