package domain

import (
	"strings"
	"testing"
)

func TestATenantOwnsTheCadenceDomainsItIsGiven(t *testing.T) {
	domains := CadenceDomains{"acme": {"orders", "billing"}, "globex": {"shipping"}}
	for _, tc := range []struct {
		tenant, domain string
		want           bool
	}{
		{"acme", "orders", true},
		{"acme", "billing", true},
		{"globex", "shipping", true},
		{"acme", "shipping", false},
		{"globex", "orders", false},
		{"initech", "orders", false},
		{"acme", "", false},
		{"", "orders", false},
	} {
		if got := domains.Owns(tc.tenant, tc.domain); got != tc.want {
			t.Errorf("Owns(%q, %q) = %v, want %v", tc.tenant, tc.domain, got, tc.want)
		}
	}
	if CadenceDomains(nil).Owns("acme", "orders") {
		t.Error("no domains: a tenant owns one")
	}
}

func TestCadenceDomainsAreGivenToOneTenantAtMost(t *testing.T) {
	for _, tc := range []struct {
		name    string
		domains CadenceDomains
		refused string
	}{
		{"none", nil, ""},
		{"apart", CadenceDomains{"acme": {"orders"}, "globex": {"shipping"}}, ""},
		{"a tenant without domains", CadenceDomains{"acme": nil}, ""},
		{"two tenants", CadenceDomains{"acme": {"orders"}, "globex": {"orders"}}, `the domain "orders" is given to both "acme" and "globex"`},
		{"twice to one", CadenceDomains{"acme": {"orders", "orders"}}, `tenant "acme" has the domain "orders" twice`},
		{"a blank domain", CadenceDomains{"acme": {" "}}, `tenant "acme" has a domain without a name`},
		{"a blank tenant", CadenceDomains{"": {"orders"}}, "a tenant without a name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.domains.Validate()
			if tc.refused == "" {
				if err != nil {
					t.Fatalf("Validate() = %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.refused) {
				t.Fatalf("Validate() = %v, want it to say %q", err, tc.refused)
			}
		})
	}
}
