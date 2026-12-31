package control

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// publishableDraft is a draft that a publish accepts.
func publishableDraft(t *testing.T) domain.Draft {
	t.Helper()
	files := makeBundleFiles()
	decoded := make(map[string][]byte, len(files))
	for name, b64 := range files {
		data, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			t.Fatal(err)
		}
		decoded[name] = data
	}
	_, sha, _, err := bundle.BuildCanonical(decoded)
	if err != nil {
		t.Fatal(err)
	}
	return domain.Draft{DraftID: "drf_1", SHA256: sha, Files: files, ExpiresAtMS: time.Now().Add(time.Hour).UnixMilli()}
}

// A publish that names an alias sets it, and takes the action that setting
// an alias takes; one that names none takes cs:function:publish alone.
func TestAPublishWithAnAliasTakesTheActionOfSettingIt(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		actions    []string
		status     int
		alias      string
	}{
		{"no alias, publish alone", `{"draft_id":"drf_1"}`, []string{"cs:function:publish"}, http.StatusCreated, ""},
		{"alias, both actions", `{"draft_id":"drf_1","alias":"prod"}`, []string{"cs:function:publish", "cs:function:alias:set"}, http.StatusCreated, "prod"},
		{"alias, publish alone", `{"draft_id":"drf_1","alias":"prod"}`, []string{"cs:function:publish"}, http.StatusForbidden, ""},
		{"alias, alias:set alone", `{"draft_id":"drf_1","alias":"prod"}`, []string{"cs:function:alias:set"}, http.StatusForbidden, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			draft := publishableDraft(t)
			var published []persistence.Publication
			store := &testutil.FakePersistence{
				GetFunctionFn: func(context.Context, string, string, string) (domain.Function, error) {
					return domain.Function{Tenant: "t_abc123", Namespace: "ns1", Name: "fn1", Runtime: "cs-js"}, nil
				},
				GetDraftFn: func(context.Context, string, string, string, string) (domain.Draft, error) { return draft, nil },
				PublishVersionFn: func(_ context.Context, p persistence.Publication) error {
					published = append(published, p)
					return nil
				},
				ReserveVersionFn:    func(context.Context, string, string, string, string) (int64, error) { return 7, nil },
				MarkDraftConsumedFn: func(context.Context, string, string, string, string, time.Duration) error { return nil },
			}
			w := httptest.NewRecorder()
			newControlServer(store, &testutil.FakeMessaging{}).publishVersion(w, controlRequest(http.MethodPost, "/publish", tc.body, map[string]string{
				"tenant": "t_abc123", "namespace": "ns1", "name": "fn1",
			}, principalWith("t_abc123", tc.actions...)))
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			if tc.status == http.StatusForbidden {
				if code := parseErrorCode(t, w.Body.Bytes()); code != cserrors.CSAuthzDenied || len(published) != 0 {
					t.Fatalf("code = %s with %d versions stored, want %s and none", code, len(published), cserrors.CSAuthzDenied)
				}
				return
			}
			if len(published) != 1 || published[0].Alias != tc.alias {
				t.Fatalf("stored %+v, want one version with the alias %q", published, tc.alias)
			}
		})
	}
}
