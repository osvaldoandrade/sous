package client

import (
	"context"
	"net/http"
	"slices"
	"testing"

	"github.com/osvaldoandrade/sous/api"
)

// pages answers a list from cursor to cursor: the page at cursor "" first.
func pages(byCursor map[string]api.List[api.Function]) func(http.ResponseWriter, request) {
	return func(w http.ResponseWriter, r request) {
		p, ok := byCursor[r.Query.Get("cursor")]
		if !ok {
			writeError(w, http.StatusBadRequest, string(api.CodeValidationFailed), "unknown cursor")
			return
		}
		writeJSON(w, http.StatusOK, p)
	}
}

func fns(names ...string) []api.Function {
	out := make([]api.Function, len(names))
	for i, n := range names {
		out[i] = api.Function{Name: n}
	}
	return out
}

func names(t *testing.T, seq func(func(api.Function, error) bool)) []string {
	t.Helper()
	var got []string
	for fn, err := range seq {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, fn.Name)
	}
	return got
}

func TestListFollowsTheCursorsToTheEnd(t *testing.T) {
	h := newHarness(t, pages(map[string]api.List[api.Function]{
		"":   {Items: fns("a", "b"), NextCursor: "c1"},
		"c1": {Items: fns(), NextCursor: "c2"},
		"c2": {Items: fns("c"), NextCursor: ""},
	}))
	got := names(t, h.c.Functions.List(context.Background(), ListOptions{Limit: 2}))
	if !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("names %v", got)
	}
	var cursors []string
	for _, r := range h.requests() {
		if r.Query.Get("limit") != "2" {
			t.Errorf("limit %q", r.Query.Get("limit"))
		}
		cursors = append(cursors, r.Query.Get("cursor"))
	}
	if !slices.Equal(cursors, []string{"", "c1", "c2"}) {
		t.Errorf("cursors %v", cursors)
	}
}

func TestListStartsAtItsCursor(t *testing.T) {
	h := newHarness(t, pages(map[string]api.List[api.Function]{"c1": {Items: fns("x")}}))
	if got := names(t, h.c.Functions.List(context.Background(), ListOptions{Cursor: "c1"})); !slices.Equal(got, []string{"x"}) {
		t.Errorf("names %v", got)
	}
}

func TestListStopsWhenTheCallerDoes(t *testing.T) {
	h := newHarness(t, pages(map[string]api.List[api.Function]{
		"":   {Items: fns("a", "b"), NextCursor: "c1"},
		"c1": {Items: fns("c")},
	}))
	for fn, err := range h.c.Functions.List(context.Background(), ListOptions{}) {
		if err != nil || fn.Name != "a" {
			t.Fatalf("%v, %v", fn, err)
		}
		break
	}
	if len(h.requests()) != 1 {
		t.Errorf("%d requests", len(h.requests()))
	}
}

func TestListYieldsAnErrorLast(t *testing.T) {
	h := newHarness(t, pages(map[string]api.List[api.Function]{"": {Items: fns("a"), NextCursor: "gone"}}))
	var got []string
	var last error
	for fn, err := range h.c.Functions.List(context.Background(), ListOptions{}) {
		if err != nil {
			last = err
			continue
		}
		got = append(got, fn.Name)
	}
	if !slices.Equal(got, []string{"a"}) || ErrorCodeOf(last) != api.CodeValidationFailed {
		t.Errorf("names %v, error %v", got, last)
	}
}

// A server that answers the cursor it was given would be read forever.
func TestListStopsAtACursorThatDoesNotMove(t *testing.T) {
	h := newHarness(t, pages(map[string]api.List[api.Function]{
		"":   {Items: fns("a"), NextCursor: "c1"},
		"c1": {Items: fns("b"), NextCursor: "c1"},
	}))
	if got := names(t, h.c.Functions.List(context.Background(), ListOptions{})); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("names %v", got)
	}
}

func TestListKeepsItsFiltersOnEveryPage(t *testing.T) {
	h := newHarness(t, func(w http.ResponseWriter, r request) {
		next := ""
		if r.Query.Get("cursor") == "" {
			next = "c1"
		}
		writeJSON(w, http.StatusOK, api.List[api.Activation]{Items: []api.Activation{{ActivationID: "x"}}, NextCursor: next})
	})
	n := 0
	for _, err := range h.c.Activations.List(context.Background(), ActivationListOptions{Status: "error", Function: "reconcile"}) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	if n != 2 {
		t.Fatalf("%d activations", n)
	}
	for _, r := range h.requests() {
		if r.Query.Get("status") != "error" || r.Query.Get("function") != "reconcile" {
			t.Errorf("query %v", r.Query)
		}
	}
	h = newHarness(t, func(w http.ResponseWriter, r request) {
		writeJSON(w, http.StatusOK, api.List[api.AuditEvent]{Items: []api.AuditEvent{{EventID: "e"}}})
	})
	for _, err := range h.c.Audit.List(context.Background(), AuditListOptions{Actor: "svc"}) {
		if err != nil {
			t.Fatal(err)
		}
	}
	if h.only().Query.Get("actor") != "svc" {
		t.Errorf("query %v", h.only().Query)
	}
}

func TestEveryListOfAFunctionPages(t *testing.T) {
	h := newHarness(t, func(w http.ResponseWriter, r request) {
		next := ""
		if r.Query.Get("cursor") == "" {
			next = "c1"
		}
		_, _ = w.Write([]byte(`{"items":[{}],"next_cursor":"` + next + `"}`))
	})
	ctx := context.Background()
	count := func(seq func(func(any, error) bool)) int {
		n := 0
		for _, err := range seq {
			if err != nil {
				t.Fatal(err)
			}
			n++
		}
		return n
	}
	for name, seq := range map[string]func(func(any, error) bool){
		"Namespaces":    anySeq(h.c.Namespaces.List(ctx, ListOptions{})),
		"Versions":      anySeq(h.c.Versions.List(ctx, "fn", ListOptions{})),
		"Aliases":       anySeq(h.c.Aliases.List(ctx, "fn", ListOptions{})),
		"Schedules":     anySeq(h.c.Schedules.List(ctx, ListOptions{})),
		"Workers":       anySeq(h.c.Workers.List(ctx, ListOptions{})),
		"Subscriptions": anySeq(h.c.Subscriptions.List(ctx, ListOptions{})),
	} {
		if n := count(seq); n != 2 {
			t.Errorf("%s: %d items over two pages", name, n)
		}
	}
}

func anySeq[T any](seq func(func(T, error) bool)) func(func(any, error) bool) {
	return func(yield func(any, error) bool) {
		for v, err := range seq {
			if !yield(v, err) {
				return
			}
		}
	}
}
