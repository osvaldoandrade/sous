package aliases

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// fakeStore is a Store with the versions 1 and 2 published.
type fakeStore struct {
	set     []domain.Alias
	aliases []domain.Alias
}

func (f *fakeStore) GetVersion(_ context.Context, _, _, _ string, version int64) (domain.Version, error) {
	if version > 2 {
		return domain.Version{}, domain.NotFound("version")
	}
	return domain.Version{Version: version}, nil
}

func (f *fakeStore) SetAlias(_ context.Context, _, _, _, alias string, version int64) error {
	f.set = append(f.set, domain.Alias{Alias: alias, Version: version})
	return nil
}

func (f *fakeStore) ListAliases(context.Context, string, string, string) ([]domain.Alias, error) {
	return f.aliases, nil
}

// liveFunctions is the storage behind functions.Service.Live: every function
// exists. The use cases of aliases call nothing else of it.
type liveFunctions struct{ functions.Store }

func (liveFunctions) GetFunction(_ context.Context, tenant, namespace, function string) (domain.Function, error) {
	return domain.Function{Tenant: tenant, Namespace: namespace, Name: function}, nil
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

func TestList(t *testing.T) {
	store := &fakeStore{aliases: []domain.Alias{{Alias: "prod", Version: 1}}}
	list, err := New(store, nil).List(context.Background(), fn1)
	if err != nil || len(list) != 1 || list[0].Alias != "prod" {
		t.Fatalf("List = %+v, %v", list, err)
	}
}
