package functions

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// readStore holds the function fn1 of acme/ns1, deleted when deleted is set,
// and answers every list with one record and the position "pos".
type readStore struct {
	deleted bool
	asked   []string
}

func (r *readStore) GetFunction(_ context.Context, tenant, namespace, function string) (domain.Function, error) {
	if function != "fn1" {
		return domain.Function{}, domain.NotFound("function")
	}
	rec := domain.Function{Tenant: tenant, Namespace: namespace, Name: function}
	if r.deleted {
		rec.DeletedAtMS = new(int64(1))
	}
	return rec, nil
}

func (r *readStore) ListFunctions(_ context.Context, _, namespace, after string, limit int) ([]domain.Function, string, error) {
	r.asked = append(r.asked, fmt.Sprint(namespace, "|", after, "|", limit))
	return []domain.Function{{Name: "fn1"}}, "pos", nil
}

func (r *readStore) ListNamespaces(context.Context, string, string, int) ([]string, string, error) {
	return []string{"ns1"}, "", nil
}

func (r *readStore) ListVersions(context.Context, string, string, string, string, int) ([]domain.Version, string, error) {
	return []domain.Version{{Version: 1}}, "pos", nil
}

func (r *readStore) GetVersion(_ context.Context, _, _, _ string, version int64) (domain.Version, error) {
	if version > 1 {
		return domain.Version{}, domain.NotFound("version")
	}
	return domain.Version{Version: version}, nil
}

var acmeFn1 = ID{Tenant: "acme", Namespace: "ns1", Name: "fn1"}

// The position the store gives becomes the cursor the client sends back.
func TestAListAnswersTheCursorOfThePositionTheStoreGives(t *testing.T) {
	store := &readStore{}
	r := NewReads(store)
	items, next, err := r.Functions(t.Context(), "acme", "ns1", paging.Request{Limit: 3, After: "fn0"})
	if err != nil || len(items) != 1 || store.asked[0] != "ns1|fn0|3" {
		t.Fatalf("Functions = %+v, %v; asked %v", items, err, store.asked)
	}
	if back, err := paging.Parse("3", next); err != nil || back.After != "pos" {
		t.Fatalf("the cursor %q reads %+v, %v", next, back, err)
	}
	if _, next, err := r.Namespaces(t.Context(), "acme", paging.Request{Limit: 3}); err != nil || next != "" {
		t.Fatalf("the last page of the namespaces has the cursor %q, %v", next, err)
	}
}

func TestTheVersionsOfAFunctionThatIsNotLiveAreNotFound(t *testing.T) {
	store := &readStore{}
	r := NewReads(store)
	if items, next, err := r.Versions(t.Context(), acmeFn1, paging.Request{Limit: 2}); err != nil || len(items) != 1 || next == "" {
		t.Fatalf("Versions = %+v, %q, %v", items, next, err)
	}
	if v, err := r.Version(t.Context(), acmeFn1, 1); err != nil || v.Version != 1 {
		t.Fatalf("Version(1) = %+v, %v", v, err)
	}
	if _, err := r.Version(t.Context(), acmeFn1, 2); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Version(2) = %v, want not found", err)
	}
	var cs *cserrors.CSError
	if _, err := r.Version(t.Context(), acmeFn1, 0); !errors.As(err, &cs) || cs.Code != cserrors.CSValidationFailed {
		t.Fatalf("Version(0) = %v, want CS_VALIDATION_FAILED", err)
	}
	ghost := ID{Tenant: "acme", Namespace: "ns1", Name: "ghost"}
	if _, _, err := r.Versions(t.Context(), ghost, paging.Request{Limit: 2}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("the versions of a function that is not there: %v", err)
	}
	store.deleted = true
	if _, _, err := r.Versions(t.Context(), acmeFn1, paging.Request{Limit: 2}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("the versions of a deleted function: %v", err)
	}
	if _, err := r.Version(t.Context(), acmeFn1, 1); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("a version of a deleted function: %v", err)
	}
}
