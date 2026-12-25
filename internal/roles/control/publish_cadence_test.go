package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// A publish takes the Cadence domains of each tenant from
// cs_cadence_poller.tenant_domains: a manifest that names a domain of
// another tenant is answered 403 CS_AUTHZ_DENIED, naming the domain, and one
// that names the tenant's own is published.
func TestPublishChecksTheCadenceDomainsOfTheConfiguration(t *testing.T) {
	for name, tc := range map[string]struct {
		domains []string
		want    int
	}{
		"the tenant's domain":     {[]string{"orders"}, http.StatusCreated},
		"another tenant's domain": {[]string{"orders", "shipping"}, http.StatusForbidden},
	} {
		t.Run(name, func(t *testing.T) {
			var m domain.Manifest
			if err := json.Unmarshal(cadenceManifest(t, ""), &m); err != nil {
				t.Fatal(err)
			}
			m.Capabilities.Cadence = &domain.ManifestCadenceCaps{Domains: tc.domains}
			manifest, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			draft, _ := freezeDraftBundle(t, map[string][]byte{
				"function.js":   []byte(`export default () => ({ statusCode: 200, body: "ok" })`),
				"manifest.json": manifest,
			})
			published := false
			store := &testutil.FakePersistence{
				GetDraftFn: func(context.Context, string, string, string, string) (domain.Draft, error) { return draft, nil },
				PublishVersionFn: func(context.Context, persistence.Publication) error {
					published = true
					return nil
				},
				MarkDraftConsumedFn: func(context.Context, string, string, string, string, time.Duration) error { return nil },
			}
			s := newControlServer(store, &testutil.FakeMessaging{})
			s.cfg.CSCadencePoller.TenantDomains = domain.CadenceDomains{"t_abc123": {"orders"}, "t_other": {"shipping"}}
			w := httptest.NewRecorder()
			s.publishVersion(w, controlRequest(http.MethodPost, "/publish", `{"draft_id":"drf_1"}`, map[string]string{
				"tenant": "t_abc123", "namespace": "ns1", "name": "starter",
			}, principalWith("t_abc123", "cs:function:publish")))
			if w.Code != tc.want {
				t.Fatalf("publish answered %d %s, want %d", w.Code, w.Body.String(), tc.want)
			}
			if published != (tc.want == http.StatusCreated) {
				t.Fatalf("published: %t", published)
			}
			if tc.want != http.StatusForbidden {
				return
			}
			var body struct {
				Error struct {
					Code    cserrors.Code `json:"code"`
					Message string        `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error.Code != cserrors.CSAuthzDenied || !strings.Contains(body.Error.Message, `"shipping"`) {
				t.Fatalf("the refusal is %+v", body.Error)
			}
		})
	}
}
