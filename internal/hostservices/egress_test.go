package hostservices

import (
	"reflect"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// The policy a tenant stored is applied as it is. One that cannot be
// compiled allows no host: falling back to no policy would widen what the
// functions of the tenant reach.
func TestEgressIsTheStoredPolicyOrDeniesAll(t *testing.T) {
	tests := []struct {
		name    string
		stored  domain.EgressPolicy
		want    egress.Policy
		invalid bool
	}{
		{
			"a policy",
			domain.EgressPolicy{AllowedHosts: []string{"api.example.com"}, AllowedCIDRs: []string{"203.0.113.0/24"}, DeniedHosts: []string{"bad.example.com"}, DefaultDeny: true, UpdatedAtMS: 7},
			egress.Policy{AllowedHosts: []string{"api.example.com"}, AllowedCIDRs: []string{"203.0.113.0/24"}, DeniedHosts: []string{"bad.example.com"}, DefaultDeny: true},
			false,
		},
		{"an empty policy", domain.EgressPolicy{}, egress.Policy{}, false},
		{"an address that is none", domain.EgressPolicy{AllowedCIDRs: []string{"not-a-cidr"}}, egress.Policy{DefaultDeny: true}, true},
		{"a wildcard in the middle", domain.EgressPolicy{AllowedHosts: []string{"api.*.example.com"}}, egress.Policy{DefaultDeny: true}, true},
		{"a denied host that is none", domain.EgressPolicy{DeniedHosts: []string{" "}}, egress.Policy{DefaultDeny: true}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, invalid := Egress(tt.stored)
			if got == nil || !reflect.DeepEqual(*got, tt.want) {
				t.Fatalf("Egress = %+v, want %+v", got, tt.want)
			}
			if (invalid != nil) != tt.invalid {
				t.Fatalf("invalid = %v, want an error: %v", invalid, tt.invalid)
			}
		})
	}
}

// What the runtimes check hosts against is the policy compiled: nothing for
// a tenant without a policy, and a refusal of every host for a policy that
// cannot be compiled.
func TestEgressMatcher(t *testing.T) {
	if m := EgressMatcher(nil); m != nil {
		t.Fatalf("no policy gave the matcher %+v", m)
	}
	listed := EgressMatcher(&egress.Policy{AllowedHosts: []string{"api.example.com"}, DefaultDeny: true})
	if listed == nil || !listed.Allowed("api.example.com") || listed.Allowed("other.example.com") {
		t.Fatal("a policy that lists a host must allow that host alone")
	}
	for name, policy := range map[string]*egress.Policy{
		"a policy that cannot be compiled": {AllowedCIDRs: []string{"not-a-cidr"}},
		"the policy that denies all":       DenyAllEgress(),
	} {
		if m := EgressMatcher(policy); m == nil || m.Allowed("api.example.com") || m.Allowed("203.0.113.9") {
			t.Errorf("%s allows a host", name)
		}
	}
}
