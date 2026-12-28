package aliases

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// fakeStore is a Store with the versions 1 and 2 published.
type fakeStore struct {
	set     []domain.Alias
	of      []domain.Incarnation
	aliases []domain.Alias
	deleted []string
}

func (f *fakeStore) GetVersion(_ context.Context, _, _, _ string, version int64) (domain.Version, error) {
	if version > 2 {
		return domain.Version{}, domain.NotFound("version")
	}
	return domain.Version{Version: version}, nil
}

func (f *fakeStore) SetAlias(_ context.Context, _, _, _ string, of domain.Incarnation, alias string, version int64) error {
	f.of = append(f.of, of)
	f.set = append(f.set, domain.Alias{Alias: alias, Version: version})
	return nil
}

func (f *fakeStore) ListAliases(context.Context, string, string, string) ([]domain.Alias, error) {
	return f.aliases, nil
}

func (f *fakeStore) GetAlias(_ context.Context, _, _, _, alias string) (domain.Alias, error) {
	for _, a := range f.aliases {
		if a.Alias == alias {
			return a, nil
		}
	}
	return domain.Alias{}, domain.NotFound("alias")
}

func (f *fakeStore) DeleteAlias(ctx context.Context, tenant, namespace, function, alias string) error {
	if _, err := f.GetAlias(ctx, tenant, namespace, function, alias); err != nil {
		return err
	}
	f.deleted = append(f.deleted, alias)
	return nil
}

// liveFunctions is the storage behind functions.Service.Live: every function
// exists, as fn1Incarnation. The use cases of aliases call nothing else of it.
type liveFunctions struct{ functions.Store }

var fn1Incarnation = domain.Incarnation{Generation: "g1", CreatedAtMS: 5}

func (liveFunctions) GetFunction(_ context.Context, tenant, namespace, function string) (domain.Function, error) {
	return domain.Function{Tenant: tenant, Namespace: namespace, Name: function, Generation: fn1Incarnation.Generation, CreatedAtMS: fn1Incarnation.CreatedAtMS}, nil
}

var fn1 = functions.ID{Tenant: "t_abc123", Namespace: "ns1", Name: "fn1"}

func target(t *testing.T, name string) Target {
	t.Helper()
	fn, err := functions.New(liveFunctions{}, nil, functions.Options{}).Live(context.Background(), fn1)
	if err != nil {
		t.Fatal(err)
	}
	tgt, err := NewTarget(fn, name)
	if err != nil {
		t.Fatal(err)
	}
	return tgt
}

func codeOf(err error) cserrors.Code {
	var cs *cserrors.CSError
	if errors.As(err, &cs) {
		return cs.Code
	}
	return ""
}

func TestNewTargetRefusesInvalidNames(t *testing.T) {
	for _, name := range []string{"_", "1", "Prod"} {
		if _, err := NewTarget(functions.Live{}, name); codeOf(err) != cserrors.CSValidationName {
			t.Errorf("NewTarget(%q) = %v, want CS_VALIDATION_NAME_INVALID", name, err)
		}
	}
}

func TestSetPointsTheAliasAtAPublishedVersion(t *testing.T) {
	store := &fakeStore{}
	now := time.UnixMilli(1_700_000_000_000)
	svc := New(store, func() time.Time { return now })
	alias, err := svc.Set(context.Background(), target(t, "prod"), 2)
	if err != nil {
		t.Fatal(err)
	}
	if alias != (domain.Alias{Alias: "prod", Version: 2, UpdatedAtMS: now.UnixMilli()}) {
		t.Fatalf("Set = %+v", alias)
	}
	if len(store.set) != 1 || store.set[0] != (domain.Alias{Alias: "prod", Version: 2}) {
		t.Fatalf("aliases set: %+v", store.set)
	}
	// The storage is told which function was found live.
	if store.of[0] != fn1Incarnation {
		t.Fatalf("the alias was set for the function %+v, want %+v", store.of[0], fn1Incarnation)
	}
}

func TestSetRefusesAVersionThatIsNotPublished(t *testing.T) {
	store := &fakeStore{}
	svc := New(store, nil)
	if _, err := svc.Set(context.Background(), target(t, "prod"), 0); codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("Set(0) = %v, want CS_VALIDATION_FAILED", err)
	}
	if _, err := svc.Set(context.Background(), target(t, "prod"), 3); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Set(3) = %v, want not found", err)
	}
	if len(store.set) != 0 {
		t.Fatalf("a refused alias was set: %+v", store.set)
	}
}

func live(t *testing.T) functions.Live {
	t.Helper()
	fn, err := functions.New(liveFunctions{}, nil, functions.Options{}).Live(context.Background(), fn1)
	if err != nil {
		t.Fatal(err)
	}
	return fn
}

func TestList(t *testing.T) {
	store := &fakeStore{aliases: []domain.Alias{{Alias: "prod", Version: 1}}}
	list, next, err := New(store, nil).List(context.Background(), live(t), paging.Request{Limit: 10})
	if err != nil || len(list) != 1 || list[0].Alias != "prod" || next != "" {
		t.Fatalf("List = %+v, %q, %v", list, next, err)
	}
}

// The aliases come by name, page by page, each once.
func TestListWalksTheAliasesByName(t *testing.T) {
	store := &fakeStore{aliases: []domain.Alias{{Alias: "prod"}, {Alias: "canary"}, {Alias: "beta"}, {Alias: "stage"}, {Alias: "alpha"}}}
	svc := New(store, nil)
	var seen []string
	page := paging.Request{Limit: 2}
	for pages := 1; ; pages++ {
		list, next, err := svc.List(context.Background(), live(t), page)
		if err != nil || len(list) > 2 || pages > 3 {
			t.Fatalf("page %d = %+v, %v", pages, list, err)
		}
		for _, a := range list {
			seen = append(seen, a.Alias)
		}
		if next == "" {
			break
		}
		if page, err = paging.Parse("2", next); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(seen, []string{"alpha", "beta", "canary", "prod", "stage"}) {
		t.Fatalf("aliases = %v", seen)
	}
}

func TestGetAndDelete(t *testing.T) {
	store := &fakeStore{aliases: []domain.Alias{{Alias: "prod", Version: 2}}}
	svc := New(store, nil)
	if got, err := svc.Get(context.Background(), target(t, "prod")); err != nil || got.Version != 2 {
		t.Fatalf("Get(prod) = %+v, %v", got, err)
	}
	if _, err := svc.Get(context.Background(), target(t, "canary")); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Get(canary) = %v, want not found", err)
	}
	if err := svc.Delete(context.Background(), target(t, "prod")); err != nil || !slices.Equal(store.deleted, []string{"prod"}) {
		t.Fatalf("Delete(prod) = %v, deleted %v", err, store.deleted)
	}
	if err := svc.Delete(context.Background(), target(t, "canary")); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Delete(canary) = %v, want not found", err)
	}
}

// A refused alias names the field at fault.
func TestARefusedAliasNamesItsField(t *testing.T) {
	_, nameErr := NewTarget(functions.Live{}, "Prod")
	_, versionErr := New(&fakeStore{}, nil).Set(context.Background(), target(t, "prod"), -1)
	for field, err := range map[string]error{"alias": nameErr, "version": versionErr} {
		var cs *cserrors.CSError
		if !errors.As(err, &cs) || len(cs.Details) != 1 || cs.Details[0].Field != field {
			t.Errorf("%s: %#v, want the field named", field, err)
		}
	}
}
