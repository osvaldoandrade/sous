package hostservices

import (
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// DenyAllEgress is the egress policy of a tenant whose own policy cannot be
// used: it allows no host.
func DenyAllEgress() *egress.Policy { return &egress.Policy{DefaultDeny: true} }

// Egress is the egress policy a tenant stored, as the runtimes apply it to
// the requests of the tenant's functions (cs.http). A stored policy that
// cannot be compiled is replaced by DenyAllEgress, and invalid says what is
// wrong with it: falling back to no policy would widen what the functions
// reach.
func Egress(stored domain.EgressPolicy) (policy *egress.Policy, invalid error) {
	policy = &egress.Policy{
		AllowedHosts: stored.AllowedHosts,
		AllowedCIDRs: stored.AllowedCIDRs,
		DeniedHosts:  stored.DeniedHosts,
		DefaultDeny:  stored.DefaultDeny,
	}
	if _, err := egress.Compile(*policy); err != nil {
		return DenyAllEgress(), err
	}
	return policy, nil
}

// EgressMatcher turns a policy into what the runtimes check hosts against
// (runtime.WithEgressMatcher). No policy is no matcher.
func EgressMatcher(policy *egress.Policy) *egress.Matcher {
	if policy == nil {
		return nil
	}
	matcher, err := egress.Compile(*policy)
	if err != nil {
		matcher, _ = egress.Compile(*DenyAllEgress())
	}
	return matcher
}
