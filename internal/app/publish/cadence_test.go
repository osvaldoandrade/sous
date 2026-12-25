package publish

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// manifestWithDomains is validManifest with capabilities.cadence listing
// domains.
func manifestWithDomains(domains string) string {
	return strings.Replace(validManifest, `"http":{`, `"cadence":{"domains":`+domains+`},"http":{`, 1)
}

// harnessWithDomains is a harness whose publishes know the Cadence domains of
// each tenant.
func harnessWithDomains(t *testing.T, manifest string, domains domain.CadenceDomains) *harness {
	t.Helper()
	h := &harness{store: &fakeStore{draft: draftOf(t, manifest, code)}, sigs: &signatures{}}
	h.svc = New(h.store, resolver{}, h.sigs, secretRefs{}, Options{
		MaxBundleBytes: 1 << 20,
		DraftTTL:       time.Hour,
		Now:            func() time.Time { return now },
		CadenceDomains: domains,
	})
	return h
}

// A version may name only the Cadence domains of its tenant: Cadence knows no
// tenants, and a function that may use a domain may act on any workflow of
// it. A publish whose manifest names another domain is refused with
// CS_AUTHZ_DENIED for the member, naming the domain, before anything is
// verified or stored.
func TestPublishRefusesACadenceDomainOfNoneOfTheTenants(t *testing.T) {
	owned := domain.CadenceDomains{fn1.Tenant: {"orders", "billing"}, "t_other": {"shipping"}}
	for name, tc := range map[string]struct {
		domains domain.CadenceDomains
		listed  string
		refused string
	}{
		"a domain of another tenant":   {owned, `["orders","shipping"]`, "shipping"},
		"a domain of no tenant":        {owned, `["unknown"]`, "unknown"},
		"any domain without the list":  {nil, `["orders"]`, "orders"},
		"a tenant without domains":     {domain.CadenceDomains{"t_other": {"orders"}}, `["orders"]`, "orders"},
		"the first of two not its own": {owned, `["payments","refunds"]`, "payments"},
	} {
		t.Run(name, func(t *testing.T) {
			h := harnessWithDomains(t, manifestWithDomains(tc.listed), tc.domains)
			_, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1"})
			if codeOf(err) != cserrors.CSAuthzDenied {
				t.Fatalf("err = %v, want %s", err, cserrors.CSAuthzDenied)
			}
			if !strings.Contains(err.Error(), `"`+tc.refused+`"`) || !strings.Contains(err.Error(), "cs_cadence_poller.tenant_domains") {
				t.Errorf("the refusal does not name the domain %q and where domains are given: %v", tc.refused, err)
			}
			var refused *cserrors.CSError
			if !errors.As(err, &refused) || len(refused.Details) != 1 || refused.Details[0].Field != "manifest.capabilities.cadence.domains" {
				t.Errorf("the refusal names no field: %+v", refused)
			}
			if len(h.sigs.verified) > 0 || len(h.store.reserved) > 0 || len(h.store.published) > 0 {
				t.Errorf("a refused publish verified %d, reserved %v, published %d", len(h.sigs.verified), h.store.reserved, len(h.store.published))
			}
		})
	}
}

// A manifest that names domains of its tenant publishes, and its version is
// stored and signed with them; one that names none needs no domain at all.
func TestPublishTakesTheCadenceDomainsOfTheTenant(t *testing.T) {
	owned := domain.CadenceDomains{fn1.Tenant: {"orders", "billing"}}
	for name, tc := range map[string]struct {
		manifest string
		domains  domain.CadenceDomains
		want     any
	}{
		"its domains":          {manifestWithDomains(`["billing","orders"]`), owned, map[string]any{"domains": []string{"billing", "orders"}}},
		"one of its domains":   {manifestWithDomains(`["orders"]`), owned, map[string]any{"domains": []string{"orders"}}},
		"no domain":            {manifestWithDomains(`[]`), nil, nil},
		"no cadence":           {validManifest, nil, nil},
		"no cadence, a tenant": {validManifest, owned, nil},
	} {
		t.Run(name, func(t *testing.T) {
			h := harnessWithDomains(t, tc.manifest, tc.domains)
			if _, err := h.svc.Publish(context.Background(), live(t), Request{DraftID: "drf_1"}); err != nil {
				t.Fatal(err)
			}
			caps := h.store.published[0].Version.Config.Capabilities
			got, named := caps["cadence"]
			if tc.want == nil && named || tc.want != nil && !reflect.DeepEqual(got, tc.want) {
				t.Errorf("capabilities.cadence = %#v, want %#v", got, tc.want)
			}
			if signed := h.sigs.verified[0].Config.Capabilities; !reflect.DeepEqual(signed, caps) {
				t.Errorf("signed %#v, stored %#v", signed, caps)
			}
		})
	}
}
