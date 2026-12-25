package publish

import (
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// cadenceDomainsField is the member of the manifest that lists the Cadence
// domains a function may use.
const cadenceDomainsField = "manifest.capabilities.cadence.domains"

// checkCadenceDomains refuses a manifest whose capabilities.cadence names a
// domain that is not one of tenant's. Cadence knows no tenants: a function
// that may use a domain may start, signal and end any workflow of it, so a
// version may name only the domains an operator gave its tenant
// (cs_cadence_poller.tenant_domains). The refusal names the first domain at
// fault; the invoker checks every call again.
func checkCadenceDomains(tenant string, m domain.Manifest, owned domain.CadenceDomains) error {
	if m.Capabilities.Cadence == nil {
		return nil
	}
	for _, name := range m.Capabilities.Cadence.Domains {
		if owned.Owns(tenant, name) {
			continue
		}
		message := fmt.Sprintf("names the Cadence domain %q, which is not one of the domains of tenant %s: an operator gives a tenant its domains in cs_cadence_poller.tenant_domains", name, tenant)
		return cserrors.New(cserrors.CSAuthzDenied, cadenceDomainsField+" "+message).
			WithDetails(cserrors.FieldError{Field: cadenceDomainsField, Message: message})
	}
	return nil
}
