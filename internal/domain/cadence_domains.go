package domain

import (
	"fmt"
	"sort"
	"strings"
)

// CadenceDomains are the Cadence domains of each tenant, by tenant. Cadence
// knows no tenants: a domain is what it keeps apart, and anyone who names a
// domain and a task list may take its tasks or start its workflows. So a
// tenant may use only the domains it is given here, and a domain is given to
// one tenant at most. A tenant left out uses none.
type CadenceDomains map[string][]string

// Owns reports whether the domain is one of the tenant's.
func (d CadenceDomains) Owns(tenant, domain string) bool {
	for _, owned := range d[tenant] {
		if owned == domain {
			return true
		}
	}
	return false
}

// Validate refuses a blank tenant or domain, and a domain given to two
// tenants, or twice to one.
func (d CadenceDomains) Validate() error {
	owner := map[string]string{}
	tenants := make([]string, 0, len(d))
	for tenant := range d {
		tenants = append(tenants, tenant)
	}
	sort.Strings(tenants)
	for _, tenant := range tenants {
		if strings.TrimSpace(tenant) == "" {
			return fmt.Errorf("a tenant without a name has domains %q", d[tenant])
		}
		for _, domain := range d[tenant] {
			if strings.TrimSpace(domain) == "" {
				return fmt.Errorf("tenant %q has a domain without a name", tenant)
			}
			if first, taken := owner[domain]; taken {
				if first == tenant {
					return fmt.Errorf("tenant %q has the domain %q twice", tenant, domain)
				}
				return fmt.Errorf("the domain %q is given to both %q and %q: a domain belongs to one tenant at most", domain, first, tenant)
			}
			owner[domain] = tenant
		}
	}
	return nil
}
