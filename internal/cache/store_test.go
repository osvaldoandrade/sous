package cache

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// revoking is a storage that revokes signing keys.
type revoking struct {
	*testutil.FakePersistence
}

func (revoking) RevokeSigningKey(_ context.Context, _, kid string, atMS int64) (domain.SigningKey, error) {
	return domain.SigningKey{KID: kid, RevokedAtMS: atMS}, nil
}

var (
	pay    = invocation.FunctionKey{Tenant: "acme", Namespace: "shop", Function: "pay"}
	refund = invocation.FunctionKey{Tenant: "acme", Namespace: "shop", Function: "refund"}
)

// entries are what the caches of a test hold, by name, with a way to load
// each: the load reports whether it had to read.
func entries(c *Invocations) map[string]func() bool {
	ctx := context.Background()
	caches := c.Caches()
	read := func(read *bool) func(context.Context) (struct{}, error) {
		return func(context.Context) (struct{}, error) { *read = true; return struct{}{}, nil }
	}
	return map[string]func() bool{
		"function pay": func() (r bool) {
			_, _ = caches.Functions.Load(ctx, pay, func(context.Context) (domain.Function, error) { r = true; return domain.Function{}, nil })
			return r
		},
		"function refund": func() (r bool) {
			_, _ = caches.Functions.Load(ctx, refund, func(context.Context) (domain.Function, error) { r = true; return domain.Function{}, nil })
			return r
		},
		"alias pay@prod": func() (r bool) {
			_, _ = caches.Aliases.Load(ctx, invocation.AliasKey{FunctionKey: pay, Created: 1, Alias: "prod"}, func(context.Context) (int64, error) { r = true; return 1, nil })
			return r
		},
		"alias pay@beta": func() (r bool) {
			_, _ = caches.Aliases.Load(ctx, invocation.AliasKey{FunctionKey: pay, Created: 1, Alias: "beta"}, func(context.Context) (int64, error) { r = true; return 1, nil })
			return r
		},
		"alias refund@prod": func() (r bool) {
			_, _ = caches.Aliases.Load(ctx, invocation.AliasKey{FunctionKey: refund, Created: 1, Alias: "prod"}, func(context.Context) (int64, error) { r = true; return 1, nil })
			return r
		},
		"version pay@1": func() (r bool) {
			_, _ = caches.Versions.Load(ctx, invocation.VersionKey{FunctionKey: pay, Created: 1, Version: 1}, func(context.Context) (domain.Version, error) { r = true; return domain.Version{}, nil })
			return r
		},
		"version refund@1": func() (r bool) {
			_, _ = caches.Versions.Load(ctx, invocation.VersionKey{FunctionKey: refund, Created: 1, Version: 1}, func(context.Context) (domain.Version, error) { r = true; return domain.Version{}, nil })
			return r
		},
		"signature of acme": func() (r bool) {
			_, _ = caches.Signatures.Load(ctx, invocation.SignatureKey{Tenant: "acme", KID: "kid_1"}, read(&r))
			return r
		},
		"signature of globex": func() (r bool) {
			_, _ = caches.Signatures.Load(ctx, invocation.SignatureKey{Tenant: "globex", KID: "kid_1"}, read(&r))
			return r
		},
		"egress of acme": func() (r bool) {
			_, _ = c.EgressPolicies().Load(ctx, "acme", func(context.Context) (*egress.Policy, error) { r = true; return nil, nil })
			return r
		},
		"egress of globex": func() (r bool) {
			_, _ = c.EgressPolicies().Load(ctx, "globex", func(context.Context) (*egress.Policy, error) { r = true; return nil, nil })
			return r
		},
	}
}

// A change made through the Store makes the caches forget what it touches,
// and nothing else, also when the change failed: it may have been made.
func TestAChangeMakesTheCachesForgetWhatItTouches(t *testing.T) {
	ctx := context.Background()
	down := cserrors.New(cserrors.CSStorageUnavailable, "down")
	for name, tc := range map[string]struct {
		change    func(*Store) error
		forgotten []string
	}{
		"a delete": {
			func(s *Store) error { return s.SoftDeleteFunction(ctx, "acme", "shop", "pay", 1) },
			[]string{"function pay", "alias pay@prod", "alias pay@beta", "version pay@1"},
		},
		"a purge": {
			func(s *Store) error { return s.PurgeFunction(ctx, "acme", "shop", "pay") },
			[]string{"function pay", "alias pay@prod", "alias pay@beta", "version pay@1"},
		},
		"an alias set": {
			func(s *Store) error { return s.SetAlias(ctx, "acme", "shop", "pay", domain.Incarnation{}, "prod", 2) },
			[]string{"alias pay@prod"},
		},
		"an alias deleted": {
			func(s *Store) error { return s.DeleteAlias(ctx, "acme", "shop", "pay", "prod") },
			[]string{"alias pay@prod"},
		},
		"a publish that moves an alias": {func(s *Store) error {
			return s.PublishVersion(ctx, persistence.Publication{Tenant: "acme", Namespace: "shop", Function: "pay", Alias: "prod"})
		}, []string{"alias pay@prod"}},
		"a publish without an alias": {func(s *Store) error {
			return s.PublishVersion(ctx, persistence.Publication{Tenant: "acme", Namespace: "shop", Function: "pay"})
		}, nil},
		"an egress policy": {
			func(s *Store) error { return s.PutEgressPolicy(ctx, "acme", domain.EgressPolicy{}) },
			[]string{"egress of acme"},
		},
		"a rotation": {
			func(s *Store) error { return s.PutSigningKey(ctx, "acme", domain.SigningKey{KID: "kid_2"}) },
			[]string{"signature of acme"},
		},
		"a revocation": {
			func(s *Store) error { _, err := s.RevokeSigningKey(ctx, "acme", "kid_1", 1); return err },
			[]string{"signature of acme"},
		},
		"an alias set that failed": {func(s *Store) error {
			if err := s.SetAlias(ctx, "acme", "shop", "pay", domain.Incarnation{}, "prod", 2); !errors.Is(err, down) {
				return errors.New("the failure of the storage was lost")
			}
			return nil
		}, []string{"alias pay@prod"}},
		"a function created": {func(s *Store) error {
			return s.CreateFunction(ctx, domain.Function{Tenant: "acme", Namespace: "shop", Name: "other"})
		}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			caches := NewInvocations(64, time.Minute, nil)
			fake := &testutil.FakePersistence{}
			if name == "an alias set that failed" {
				fake.SetAliasFn = func(context.Context, string, string, string, domain.Incarnation, string, int64) error { return down }
			}
			store := caches.Store(revoking{fake})
			loads := entries(caches)
			for _, load := range loads {
				load()
			}
			if err := tc.change(store); err != nil {
				t.Fatal(err)
			}
			for entry, load := range loads {
				if read := load(); read != slices.Contains(tc.forgotten, entry) {
					t.Errorf("%s read again: %v", entry, read)
				}
			}
		})
	}
}

// A storage that cannot revoke keys is not made one by the wrapper.
func TestAStoreThatCannotRevokeSaysSo(t *testing.T) {
	store := NewInvocations(8, time.Second, nil).Store(&testutil.FakePersistence{})
	_, err := store.RevokeSigningKey(context.Background(), "acme", "kid_1", 1)
	if csErr, ok := errors.AsType[*cserrors.CSError](err); !ok || csErr.Code != cserrors.CSInternal {
		t.Fatalf("err = %v", err)
	}
}
