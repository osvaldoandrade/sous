package control

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The lists of the control plane, on the storage: each walks its records
// page by page, each once, refuses a bad limit or cursor, and shows a tenant
// its own records only.

// page is the answer of a list.
type page struct {
	Items      []map[string]any `json:"items"`
	NextCursor string           `json:"next_cursor"`
}

// walkPages reads every page of the list at path, limit items at a time,
// and returns the items and the number of pages. path may carry a query.
func walkPages(t *testing.T, get func(path string) (int, []byte), path string, limit int) ([]map[string]any, int) {
	t.Helper()
	var all []map[string]any
	cursor := ""
	for pages := 1; ; pages++ {
		q := url.Values{"limit": {fmt.Sprint(limit)}}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		sep := "?"
		if strings.Contains(path, "?") {
			sep = "&"
		}
		status, body := get(path + sep + q.Encode())
		var p page
		if status != http.StatusOK || json.Unmarshal(body, &p) != nil || p.Items == nil {
			t.Fatalf("GET %s, page %d: %d %s", path, pages, status, body)
		}
		if len(p.Items) > limit {
			t.Fatalf("GET %s, page %d holds %d items, more than %d", path, pages, len(p.Items), limit)
		}
		all = append(all, p.Items...)
		if p.NextCursor == "" {
			return all, pages
		}
		if pages > 50 {
			t.Fatalf("GET %s: the pages never end", path)
		}
		cursor = p.NextCursor
	}
}

func (a *adminRouter) get(path string) (int, []byte) {
	rec := a.do(http.MethodGet, path, "")
	return rec.Code, rec.Body.Bytes()
}

// field returns the values of key in items, joined by spaces.
func field(items []map[string]any, key string) string {
	out := make([]string, len(items))
	for i, item := range items {
		out[i] = fmt.Sprint(item[key])
	}
	return strings.Join(out, " ")
}

func (a *adminRouter) wantCode(status int, code cserrors.Code, method, path string) {
	a.t.Helper()
	rec := a.do(method, path, "")
	if rec.Code != status || parseErrorCode(a.t, rec.Body.Bytes()) != code {
		a.t.Fatalf("%s %s = %d %s, want %d %s", method, path, rec.Code, rec.Body, status, code)
	}
}

func TestTheFunctionsNamespacesVersionsAndAliasesAreListed(t *testing.T) {
	a := newAdminRouter(t)
	for _, name := range []string{"fn4", "fn1", "fn3", "fn5", "fn2"} {
		a.createFunction(name)
	}
	a.want(http.StatusCreated, http.MethodPost, "/v1/tenants/t_abc123/namespaces/ns2/functions", `{"name":"other"}`)
	check(t, a.store.CreateFunction(context.Background(), domain.Function{Tenant: "t_zzz999", Namespace: "ns1", Name: "stranger"}))

	functions, pages := walkPages(t, a.get, nsPath+"functions", 2)
	if got := field(functions, "name"); got != "fn1 fn2 fn3 fn4 fn5" || pages != 3 {
		t.Fatalf("functions = %q in %d pages", got, pages)
	}
	if namespaces, _ := walkPages(t, a.get, "/v1/tenants/t_abc123/namespaces", 1); field(namespaces, "name") != "ns1 ns2" {
		t.Fatalf("namespaces = %q", field(namespaces, "name"))
	}

	for i := 0; i < 3; i++ {
		a.publish("fn1", "")
	}
	versions, pages := walkPages(t, a.get, fnPath+"fn1/versions", 2)
	if got := field(versions, "version"); got != "1 2 3" || pages != 2 {
		t.Fatalf("versions = %q in %d pages", got, pages)
	}
	if v := a.want(http.StatusOK, http.MethodGet, fnPath+"fn1/versions/2", ""); v["version"] != 2.0 || v["sha256"] == "" {
		t.Fatalf("version 2 = %v", v)
	}
	a.wantCode(http.StatusNotFound, cserrors.CSNotFound, http.MethodGet, fnPath+"fn1/versions/9")
	a.wantCode(http.StatusBadRequest, cserrors.CSValidationFailed, http.MethodGet, fnPath+"fn1/versions/two")
	a.wantCode(http.StatusNotFound, cserrors.CSNotFound, http.MethodGet, fnPath+"ghost/versions")
	a.wantCode(http.StatusNotFound, cserrors.CSNotFound, http.MethodGet, fnPath+"ghost/versions/1")

	for _, alias := range []string{"prod", "canary", "beta"} {
		a.want(http.StatusOK, http.MethodPut, fnPath+"fn1/aliases/"+alias, `{"version":2}`)
	}
	aliases, pages := walkPages(t, a.get, fnPath+"fn1/aliases", 2)
	if got := field(aliases, "alias"); got != "beta canary prod" || pages != 2 {
		t.Fatalf("aliases = %q in %d pages", got, pages)
	}
	a.wantCode(http.StatusNotFound, cserrors.CSNotFound, http.MethodGet, fnPath+"ghost/aliases")
}

func TestAnAliasIsReadAndDeleted(t *testing.T) {
	a := newAdminRouter(t)
	a.createFunction("fn1")
	a.publish("fn1", "prod")
	if got := a.want(http.StatusOK, http.MethodGet, fnPath+"fn1/aliases/prod", ""); got["alias"] != "prod" || got["version"] != 1.0 {
		t.Fatalf("the alias = %v", got)
	}
	rec := a.do(http.MethodDelete, fnPath+"fn1/aliases/prod", "")
	if rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("DELETE the alias = %d %q, want 204 and no body", rec.Code, rec.Body)
	}
	a.wantCode(http.StatusNotFound, cserrors.CSNotFound, http.MethodGet, fnPath+"fn1/aliases/prod")
	a.wantCode(http.StatusNotFound, cserrors.CSNotFound, http.MethodDelete, fnPath+"fn1/aliases/prod")
	if rec := a.do(http.MethodPost, fnPath+"fn1:invoke", `{"ref":{"alias":"prod"}}`); rec.Code != http.StatusNotFound {
		t.Fatalf("invoking through the deleted alias = %d %s, want 404", rec.Code, rec.Body)
	}
	a.wantCode(http.StatusBadRequest, cserrors.CSValidationName, http.MethodGet, fnPath+"fn1/aliases/Prod")
	a.wantCode(http.StatusNotFound, cserrors.CSNotFound, http.MethodDelete, fnPath+"ghost/aliases/prod")
	// The version stays.
	a.want(http.StatusOK, http.MethodGet, fnPath+"fn1/versions/1", "")
}

func TestTheSchedulesAreListedAndRead(t *testing.T) {
	a := newAdminRouter(t)
	for _, name := range []string{"sch-c", "sch-a", "sch-b"} {
		a.want(http.StatusCreated, http.MethodPost, nsPath+"schedules", fmt.Sprintf(`{"name":%q,"every_seconds":60,"ref":{"function":"fn1","alias":"prod"}}`, name))
	}
	schedules, pages := walkPages(t, a.get, nsPath+"schedules", 2)
	if got := field(schedules, "name"); got != "sch-a sch-b sch-c" || pages != 2 {
		t.Fatalf("schedules = %q in %d pages", got, pages)
	}
	if got := a.want(http.StatusOK, http.MethodGet, nsPath+"schedules/sch-b", ""); got["every_seconds"] != 60.0 || got["tenant"] != "t_abc123" {
		t.Fatalf("the schedule = %v", got)
	}
	a.wantCode(http.StatusNotFound, cserrors.CSNotFound, http.MethodGet, nsPath+"schedules/sch-z")
	a.wantCode(http.StatusBadRequest, cserrors.CSValidationName, http.MethodGet, nsPath+"schedules/Sch")
	if other, _ := walkPages(t, a.get, "/v1/tenants/t_abc123/namespaces/ns2/schedules", 2); len(other) != 0 {
		t.Fatalf("another namespace lists %v", other)
	}
}

func TestTheActivationsAreListedNewestFirst(t *testing.T) {
	a := newAdminRouter(t)
	ctx := context.Background()
	record := func(tenant, id, function, status string, startMS int64) {
		t.Helper()
		rec := domain.Activation{
			ActivationID: id, Tenant: tenant, Namespace: "ns1", Function: function, Status: status, StartMS: startMS,
			Result: &domain.FunctionResponse{StatusCode: 200, Body: "secret result"},
		}
		check(t, a.store.RecordActivation(ctx, rec, nil, time.Hour))
	}
	record("t_abc123", "act-1", "fn1", "success", 1000)
	record("t_abc123", "act-2", "fn2", "error", 2000)
	record("t_abc123", "act-3", "fn1", "success", 3000)
	record("t_zzz999", "act-9", "fn1", "success", 2500)
	const path = "/v1/tenants/t_abc123/activations"
	all, pages := walkPages(t, a.get, path, 2)
	if got := field(all, "activation_id"); got != "act-3 act-2 act-1" || pages != 2 {
		t.Fatalf("activations = %q in %d pages", got, pages)
	}
	if all[0]["result"] != nil {
		t.Fatalf("a listed activation carries its result: %v", all[0])
	}
	for query, want := range map[string]string{
		"?namespace=ns1&function=fn1": "act-3 act-1",
		"?function=fn2":               "act-2",
		"?status=success":             "act-3 act-1",
		"?since=2000&until=3000":      "act-2",
		"?namespace=ns2":              "",
	} {
		if got, _ := walkPages(t, a.get, path+query, 1); field(got, "activation_id") != want {
			t.Errorf("activations %s = %q, want %q", query, field(got, "activation_id"), want)
		}
	}
	for _, query := range []string{"?since=yesterday", "?until=-1", "?since=1.5"} {
		a.wantCode(http.StatusBadRequest, cserrors.CSValidationFailed, http.MethodGet, path+query)
	}
}

// Every list refuses a limit out of 1 to 500, and a cursor that it did not
// give, whatever else a list of the same tenant gave.
func TestTheListsRefuseABadLimitOrCursor(t *testing.T) {
	a := newAdminRouter(t)
	a.createFunction("fn1")
	a.createFunction("fn2")
	a.publish("fn1", "prod")
	lists := []string{
		"/v1/tenants/t_abc123/namespaces", nsPath + "functions", fnPath + "fn1/versions", fnPath + "fn1/aliases",
		nsPath + "schedules", "/v1/tenants/t_abc123/activations", "/v1/tenants/t_abc123/audit",
	}
	for _, list := range lists {
		for _, limit := range []string{"0", "-1", "501", "ten"} {
			a.wantCode(http.StatusBadRequest, cserrors.CSValidationFailed, http.MethodGet, list+"?limit="+limit)
		}
		a.wantCode(http.StatusBadRequest, cserrors.CSValidationFailed, http.MethodGet, list+"?cursor=nope")
		a.want(http.StatusOK, http.MethodGet, list+"?limit=500", "")
	}
	var p page
	status, body := a.get(nsPath + "functions?limit=1")
	if status != http.StatusOK || json.Unmarshal(body, &p) != nil || p.NextCursor == "" {
		t.Fatalf("a page of the functions: %d %s", status, body)
	}
	for _, list := range []string{nsPath + "schedules", "/v1/tenants/t_abc123/activations", "/v1/tenants/t_abc123/namespaces/ns2/functions"} {
		a.wantCode(http.StatusBadRequest, cserrors.CSValidationFailed, http.MethodGet, list+"?cursor="+p.NextCursor)
	}
}

// A token of one tenant lists nothing of another.
func TestTheListsKeepToTheTenantOfTheToken(t *testing.T) {
	s := newControlServer(&testutil.FakePersistence{}, &testutil.FakeMessaging{})
	router := s.router(oneToken{token: "t", principal: *principalWith("t_other1", "role:admin")})
	for _, path := range []string{
		"/v1/tenants/t_abc123/namespaces", nsPath + "functions", fnPath + "fn1/versions", fnPath + "fn1/versions/1",
		fnPath + "fn1/aliases", fnPath + "fn1/aliases/prod", nsPath + "schedules", nsPath + "schedules/nightly",
		"/v1/tenants/t_abc123/activations", "/v1/tenants/t_abc123/audit",
	} {
		a := &adminRouter{t: t, router: router}
		a.wantCode(http.StatusForbidden, cserrors.CSAuthzResourceMis, http.MethodGet, path)
	}
	a := &adminRouter{t: t, router: router}
	a.wantCode(http.StatusForbidden, cserrors.CSAuthzResourceMis, http.MethodDelete, fnPath+"fn1/aliases/prod")
}

// The audit history is walked page by page, newest first, with no event left
// out: what since selects is reached whatever the limit.
func TestTheAuditHistoryIsWalkedWithACursor(t *testing.T) {
	s, _, _ := newAuditTestServer(t, &testutil.FakePersistence{}, &testutil.FakeMessaging{})
	base := time.Now().Add(-time.Hour)
	for i := range 7 {
		ev := audit.NewEvent("t1", fmt.Sprint("u", i%2), "function.publish", "fn://t1/ns/f", audit.OutcomeSuccess)
		ev.EventID, ev.Timestamp = fmt.Sprint("evt_", i), base.Add(time.Duration(i)*time.Minute)
		if err := s.recorder.AfterCommit(context.Background(), ev); err != nil {
			t.Fatal(err)
		}
	}
	router := s.router(oneToken{token: "t", principal: *principalWith("t1", "cs:audit:read")})
	a := &adminRouter{t: t, router: router}
	events, pages := walkPages(t, a.get, "/v1/tenants/t1/audit", 2)
	if got := field(events, "event_id"); got != "evt_6 evt_5 evt_4 evt_3 evt_2 evt_1 evt_0" || pages != 4 {
		t.Fatalf("the history = %q in %d pages", got, pages)
	}
	since := base.Add(2 * time.Minute).UnixMilli()
	events, _ = walkPages(t, a.get, fmt.Sprintf("/v1/tenants/t1/audit?actor=u0&since=%d", since), 1)
	if got := field(events, "event_id"); got != "evt_6 evt_4 evt_2" {
		t.Fatalf("the events of u0 since the third = %q", got)
	}
	a.wantCode(http.StatusBadRequest, cserrors.CSValidationFailed, http.MethodGet, "/v1/tenants/t1/audit?since=soon")
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
