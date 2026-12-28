package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	cronpkg "github.com/osvaldoandrade/sous/internal/scheduler"
)

const fnPath = nsPath + "functions/"

// want fails the test unless the answer has the status.
func (a *adminRouter) want(status int, method, path, body string) map[string]any {
	a.t.Helper()
	rec := a.do(method, path, body)
	if rec.Code != status {
		a.t.Fatalf("%s %s = %d %s, want %d", method, path, rec.Code, rec.Body, status)
	}
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return out
}

func (a *adminRouter) createFunction(name string) {
	a.t.Helper()
	a.want(http.StatusCreated, http.MethodPost, nsPath+"functions", fmt.Sprintf(`{"name":%q}`, name))
}

// publish uploads a draft and publishes it, behind alias if one is given,
// and returns the version.
func (a *adminRouter) publish(name, alias string) int64 {
	a.t.Helper()
	files, _ := json.Marshal(map[string]any{"files": makeBundleFiles()})
	draft := a.want(http.StatusOK, http.MethodPut, fnPath+name+"/draft", string(files))
	body, _ := json.Marshal(map[string]any{
		"draft_id": draft["draft_id"], "alias": alias,
		"config": map[string]any{"authz": map[string]any{"invoke_http_roles": []string{"role:admin"}}},
	})
	published := a.want(http.StatusCreated, http.MethodPost, fnPath+name+"/versions", string(body))
	return int64(published["version"].(float64))
}

// A function created again after a delete starts afresh: no aliases, none of
// the old versions, and version numbers after the old ones, never the same.
func TestADeletedFunctionCanBeCreatedAgainFresh(t *testing.T) {
	a := newAdminRouter(t)
	ctx := context.Background()
	a.createFunction("reborn")
	a.publish("reborn", "prod")
	if v := a.publish("reborn", ""); v != 2 {
		t.Fatalf("second version = %d", v)
	}
	a.want(http.StatusNoContent, http.MethodDelete, fnPath+"reborn", "")
	a.want(http.StatusNotFound, http.MethodGet, fnPath+"reborn", "")

	a.createFunction("reborn")
	if aliases := a.want(http.StatusOK, http.MethodGet, fnPath+"reborn/aliases", "")["items"]; aliases != nil && len(aliases.([]any)) != 0 {
		t.Fatalf("the function created again has the aliases %v", aliases)
	}
	if _, err := a.store.GetVersion(ctx, "t_abc123", "ns1", "reborn", 1); !errors.Is(err, persistence.ErrNotFound) {
		t.Fatalf("version 1 of the deleted function is still there: %v", err)
	}
	if v := a.publish("reborn", "prod"); v != 3 {
		t.Fatalf("the first version of the function created again is %d, want 3", v)
	}
}

// Deleting a function removes the schedules, subscriptions and activities of
// worker bindings that run it, and nothing that runs another function.
func TestDeletingAFunctionRemovesWhatTriggersIt(t *testing.T) {
	a := newAdminRouter(t)
	ctx := context.Background()
	var unscheduled []string
	a.broker.DeleteScheduleFn = func(_ context.Context, name string) error {
		unscheduled = append(unscheduled, name)
		return nil
	}
	a.createFunction("billing")
	a.createFunction("other")
	for name, target := range map[string]string{"nightly": "billing", "hourly": "other"} {
		a.want(http.StatusCreated, http.MethodPost, nsPath+"schedules", fmt.Sprintf(`{"name":%q,"every_seconds":60,"ref":{"function":%q}}`, name, target))
		a.want(http.StatusCreated, http.MethodPost, nsPath+"subscriptions", fmt.Sprintf(`{"name":%q,"topic":%q,"ref":{"function":%q}}`, name, name, target))
	}
	a.want(http.StatusCreated, http.MethodPost, nsPath+"cadence/workers",
		`{"name":"mixed","domain":"d","tasklist":"tl","worker_id":"w","activity_map":{"Charge":{"function":"billing"},"Report":{"function":"other"}}}`)
	a.want(http.StatusCreated, http.MethodPost, nsPath+"cadence/workers",
		`{"name":"solo","domain":"d","tasklist":"tl2","worker_id":"w","activity_map":{"Charge":{"function":"billing"}}}`)

	a.want(http.StatusNoContent, http.MethodDelete, fnPath+"billing", "")

	if _, err := a.store.GetSchedule(ctx, "t_abc123", "ns1", "nightly"); !errors.Is(err, persistence.ErrNotFound) {
		t.Errorf("the schedule of the deleted function is still there: %v", err)
	}
	if !slices.Equal(unscheduled, []string{cronpkg.QueueName("t_abc123", "ns1", "nightly")}) {
		t.Errorf("rules removed from the queue: %v, want the one of nightly", unscheduled)
	}
	if _, err := a.store.GetSchedule(ctx, "t_abc123", "ns1", "hourly"); err != nil {
		t.Errorf("the schedule of another function is gone: %v", err)
	}
	if _, err := a.store.GetSubscriptionBinding(ctx, "t_abc123", "ns1", "nightly"); !errors.Is(err, persistence.ErrNotFound) {
		t.Errorf("the subscription of the deleted function is still there: %v", err)
	}
	if _, err := a.store.GetSubscriptionBinding(ctx, "t_abc123", "ns1", "hourly"); err != nil {
		t.Errorf("the subscription of another function is gone: %v", err)
	}
	workers := map[string]domain.WorkerBinding{}
	all, err := a.store.ListAllWorkerBindings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range all {
		workers[b.Name] = b
	}
	if _, ok := workers["solo"]; ok {
		t.Errorf("the binding whose only activity ran the deleted function is still there")
	}
	if mixed := workers["mixed"]; len(mixed.ActivityMap) != 1 || mixed.ActivityMap["Report"].Function != "other" {
		t.Errorf("the activities of the other binding = %+v, want only Report", mixed.ActivityMap)
	}
}

// Drafts and versions belong to a function that exists.
func TestDraftsAndPublishesNeedALiveFunction(t *testing.T) {
	a := newAdminRouter(t)
	files, _ := json.Marshal(map[string]any{"files": makeBundleFiles()})
	rec := a.do(http.MethodPut, fnPath+"ghost/draft", string(files))
	if rec.Code != http.StatusNotFound || parseErrorCode(t, rec.Body.Bytes()) != cserrors.CSNotFound {
		t.Fatalf("a draft of a function that was never created: %d %s, want 404", rec.Code, rec.Body)
	}
	// A draft stored before the function went away does not publish.
	draft := domain.Draft{DraftID: "drf_ghost", SHA256: "x", Files: makeBundleFiles(), ExpiresAtMS: time.Now().Add(time.Hour).UnixMilli()}
	ctx := context.Background()
	if err := a.store.CreateFunction(ctx, domain.Function{Tenant: "t_abc123", Namespace: "ns1", Name: "ghost"}); err != nil {
		t.Fatal(err)
	}
	if err := a.store.PutDraft(ctx, "t_abc123", "ns1", "ghost", domain.Incarnation{}, draft, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := a.store.SoftDeleteFunction(ctx, "t_abc123", "ns1", "ghost", 1); err != nil {
		t.Fatal(err)
	}
	rec = a.do(http.MethodPost, fnPath+"ghost/versions", `{"draft_id":"drf_ghost"}`)
	if rec.Code != http.StatusNotFound || parseErrorCode(t, rec.Body.Bytes()) != cserrors.CSNotFound {
		t.Fatalf("publishing for a function whose delete has started: %d %s, want 404", rec.Code, rec.Body)
	}

	a.createFunction("gone")
	a.want(http.StatusNoContent, http.MethodDelete, fnPath+"gone", "")
	a.want(http.StatusNotFound, http.MethodPut, fnPath+"gone/draft", string(files))
}

// A delete that stopped after it marked the function is finished by deleting
// again; until then the name cannot be taken.
func TestAnInterruptedDeleteIsFinishedByDeletingAgain(t *testing.T) {
	a := newAdminRouter(t)
	a.createFunction("half")
	a.publish("half", "prod")
	if err := a.store.SoftDeleteFunction(context.Background(), "t_abc123", "ns1", "half", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	a.want(http.StatusConflict, http.MethodPost, nsPath+"functions", `{"name":"half"}`)
	a.want(http.StatusNoContent, http.MethodDelete, fnPath+"half", "")
	a.want(http.StatusNotFound, http.MethodDelete, fnPath+"half", "")
	a.createFunction("half")
	if aliases := a.want(http.StatusOK, http.MethodGet, fnPath+"half/aliases", "")["items"]; aliases != nil && len(aliases.([]any)) != 0 {
		t.Fatalf("the function created again has the aliases %v", aliases)
	}
}

// An invocation that nobody waits for is checked before it is queued: the
// invoker's refusal would reach nobody.
func TestQueuingADeletedFunctionIsNotFound(t *testing.T) {
	a := newAdminRouter(t)
	queued := 0
	a.broker.PublishInvocationFn = func(context.Context, domain.InvocationRequest) error {
		queued++
		return nil
	}
	a.createFunction("parked")
	a.publish("parked", "prod")
	if err := a.store.SoftDeleteFunction(context.Background(), "t_abc123", "ns1", "parked", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	rec := a.do(http.MethodPost, fnPath+"parked:invoke", `{"ref":{"alias":"prod"},"mode":"async","event":{}}`)
	if rec.Code != http.StatusNotFound || parseErrorCode(t, rec.Body.Bytes()) != cserrors.CSNotFound || queued != 0 {
		t.Fatalf("queuing a deleted function: %d %s, %d queued; want 404 and nothing queued", rec.Code, rec.Body, queued)
	}
}
