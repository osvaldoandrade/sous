package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx/idempotent"
)

// doKeyed sends a request with an Idempotency-Key.
func (a *adminRouter) doKeyed(key, method, path, body string) *httptest.ResponseRecorder {
	a.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer t")
	req.Header.Set(idempotent.Header, key)
	rec := httptest.NewRecorder()
	a.router.ServeHTTP(rec, req)
	return rec
}

// A POST or PUT of the control plane with an Idempotency-Key takes effect
// once, on the real storage: the same request again gets the stored answer,
// another one with the key is a conflict and changes nothing.
func TestTheControlPlaneHonoursAnIdempotencyKey(t *testing.T) {
	a := newAdminRouter(t)
	create := `{"name":"keyed"}`
	first := a.doKeyed("create-keyed-1", http.MethodPost, nsPath+"functions", create)
	again := a.doKeyed("create-keyed-1", http.MethodPost, nsPath+"functions", create)
	if first.Code != http.StatusCreated || again.Code != http.StatusCreated || again.Header().Get(idempotent.ReplayHeader) != "1" || again.Body.String() != first.Body.String() {
		t.Fatalf("create: %d, again %d %v %s", first.Code, again.Code, again.Header(), again.Body)
	}
	other := a.doKeyed("create-keyed-1", http.MethodPost, nsPath+"functions", `{"name":"keyed","runtime":"cs-python"}`)
	if other.Code != http.StatusConflict || parseErrorCode(t, other.Body.Bytes()) != cserrors.CSIdempotencyConflict {
		t.Fatalf("another body with the key: %d %s", other.Code, other.Body)
	}
	if fn := a.want(http.StatusOK, http.MethodGet, fnPath+"keyed", "")["function"].(map[string]any); fn["runtime"] != "cs-js" {
		t.Fatalf("the function changed: %v", fn)
	}

	files, _ := json.Marshal(map[string]any{"files": makeBundleFiles()})
	draft := a.doKeyed("draft-keyed-1", http.MethodPut, fnPath+"keyed/draft", string(files))
	draftAgain := a.doKeyed("draft-keyed-1", http.MethodPut, fnPath+"keyed/draft", string(files))
	if draft.Code != http.StatusOK || draftAgain.Header().Get(idempotent.ReplayHeader) != "1" || draftAgain.Body.String() != draft.Body.String() {
		t.Fatalf("one upload made two drafts: %s and %s", draft.Body, draftAgain.Body)
	}
	var uploaded map[string]any
	_ = json.Unmarshal(draft.Body.Bytes(), &uploaded)
	publish, _ := json.Marshal(map[string]any{"draft_id": uploaded["draft_id"], "alias": "prod"})
	version := a.doKeyed("publish-keyed-1", http.MethodPost, fnPath+"keyed/versions", string(publish))
	versionAgain := a.doKeyed("publish-keyed-1", http.MethodPost, fnPath+"keyed/versions", string(publish))
	if version.Code != http.StatusCreated || versionAgain.Code != http.StatusCreated || versionAgain.Body.String() != version.Body.String() {
		t.Fatalf("publish: %d %s, again %d %s", version.Code, version.Body, versionAgain.Code, versionAgain.Body)
	}
}

// An error is not stored: the request repeated with its key runs again.
func TestTheControlPlaneRunsAFailedKeyedRequestAgain(t *testing.T) {
	a := newAdminRouter(t)
	if rec := a.doKeyed("alias-keyed-1", http.MethodPut, fnPath+"later/aliases/prod", `{"version":1}`); rec.Code != http.StatusNotFound {
		t.Fatalf("an alias of a function that does not exist: %d %s", rec.Code, rec.Body)
	}
	a.createFunction("later")
	a.publish("later", "")
	if rec := a.doKeyed("alias-keyed-1", http.MethodPut, fnPath+"later/aliases/prod", `{"version":1}`); rec.Code != http.StatusOK || rec.Header().Get(idempotent.ReplayHeader) != "" {
		t.Fatalf("the alias once the function exists: %d %v %s", rec.Code, rec.Header(), rec.Body)
	}
}

// The rotation of a signing key does not honour a key: its answer holds the
// private key, which the control plane never stores.
func TestARotationIsNotStoredForItsKey(t *testing.T) {
	a := newAdminRouter(t)
	first := a.doKeyed("rotate-keyed-1", http.MethodPost, "/v1/tenants/t_abc123/signing-keys/rotate", "")
	again := a.doKeyed("rotate-keyed-1", http.MethodPost, "/v1/tenants/t_abc123/signing-keys/rotate", "")
	if first.Code != http.StatusOK || again.Code != http.StatusOK || again.Header().Get(idempotent.ReplayHeader) != "" || first.Body.String() == again.Body.String() {
		t.Fatalf("rotate: %d, again %d %v", first.Code, again.Code, again.Header())
	}
}

// An async :invoke with an Idempotency-Key runs as the activation its key
// names, as at the gateway: when the first attempt fails to queue, its retry
// queues the same activation, so the invoker runs it once whichever attempt
// reaches it.
func TestAKeyedInvocationRunsAsTheActivationOfItsKey(t *testing.T) {
	a := newAdminRouter(t)
	a.createFunction("keyedrun")
	a.publish("keyedrun", "prod")
	var queued []string
	refuse := true
	a.broker.PublishInvocationFn = func(_ context.Context, req domain.InvocationRequest) error {
		queued = append(queued, req.ActivationID)
		if refuse {
			refuse = false
			return cserrors.New(cserrors.CSCodeQUnavailable, "codeQ is down")
		}
		return nil
	}
	invoke := `{"mode":"async","ref":{"alias":"prod"},"event":{}}`
	if rec := a.doKeyed("invoke-keyed-1", http.MethodPost, fnPath+"keyedrun:invoke", invoke); rec.Code < 500 {
		t.Fatalf("the first attempt, with codeQ down: %d %s", rec.Code, rec.Body)
	}
	rec := a.doKeyed("invoke-keyed-1", http.MethodPost, fnPath+"keyedrun:invoke", invoke)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("the retry: %d %s", rec.Code, rec.Body)
	}
	var answer map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &answer)
	if len(queued) != 2 || queued[0] != queued[1] || answer["activation_id"] != queued[1] {
		t.Fatalf("the attempts queued %v and answered %v: one activation was wanted", queued, answer["activation_id"])
	}
	other := a.doKeyed("invoke-keyed-2", http.MethodPost, fnPath+"keyedrun:invoke", invoke)
	var second map[string]any
	_ = json.Unmarshal(other.Body.Bytes(), &second)
	if other.Code != http.StatusAccepted || second["activation_id"] == answer["activation_id"] {
		t.Fatalf("another key ran as the same activation: %d %v", other.Code, second)
	}
}

// A PUT of a schedule with an Idempotency-Key takes effect once, as the other
// PUTs of the control plane do: repeated, it gets the stored answer and does
// not change the schedule again, and another body with the key is a
// conflict.
func TestAnUpdateOfAScheduleHonoursAnIdempotencyKey(t *testing.T) {
	a := newAdminRouter(t)
	if rec := a.do(http.MethodPost, nsPath+"schedules", `{"name":"nightly","every_seconds":60,"ref":{"function":"fn1"}}`); rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	faster := `{"every_seconds":30,"ref":{"function":"fn1"}}`
	first := a.doKeyed("update-keyed-1", http.MethodPut, nsPath+"schedules/nightly", faster)
	if first.Code != http.StatusOK || first.Header().Get(idempotent.ReplayHeader) != "" {
		t.Fatalf("the update: %d %v %s", first.Code, first.Header(), first.Body)
	}
	if rec := a.do(http.MethodPut, nsPath+"schedules/nightly", `{"every_seconds":90,"ref":{"function":"fn1"}}`); rec.Code != http.StatusOK {
		t.Fatalf("an update without the key: %d %s", rec.Code, rec.Body)
	}
	again := a.doKeyed("update-keyed-1", http.MethodPut, nsPath+"schedules/nightly", faster)
	if again.Code != http.StatusOK || again.Header().Get(idempotent.ReplayHeader) != "1" || again.Body.String() != first.Body.String() {
		t.Fatalf("the update again with its key: %d %v %s", again.Code, again.Header(), again.Body)
	}
	other := a.doKeyed("update-keyed-1", http.MethodPut, nsPath+"schedules/nightly", `{"every_seconds":45,"ref":{"function":"fn1"}}`)
	if other.Code != http.StatusConflict || parseErrorCode(t, other.Body.Bytes()) != cserrors.CSIdempotencyConflict {
		t.Fatalf("another body with the key: %d %s", other.Code, other.Body)
	}
	if got := a.want(http.StatusOK, http.MethodGet, nsPath+"schedules/nightly", ""); got["every_seconds"] != 90.0 {
		t.Fatalf("the schedule after the replay and the conflict: %v, want every 90 s", got)
	}
}
