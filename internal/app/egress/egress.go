// Package egress holds the use cases of a tenant's egress policy: the hosts
// and addresses its functions may reach (roadmap E6.02).
package egress

import (
	"context"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rtegress "github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// Store keeps the egress policies. persistence.Provider satisfies it.
type Store interface {
	// GetEgressPolicy fails with domain.ErrNotFound for a tenant without
	// a policy.
	GetEgressPolicy(ctx context.Context, tenant string) (domain.EgressPolicy, error)
	// PutEgressPolicy stores the policy and stamps its UpdatedAtMS.
	PutEgressPolicy(ctx context.Context, tenant string, policy domain.EgressPolicy) error
}

// Applied is the policy that applies to the functions of a tenant, and
// whether the tenant configured it.
type Applied struct {
	Policy domain.EgressPolicy
	// Configured is false for a tenant without a policy of its own.
	// Nothing then limits its functions beyond their manifests'
	// http.allowHosts and the block of private addresses, which is what
	// the zero Policy, default_deny false with no lists, does too.
	Configured bool
}

// Service holds the use cases of egress policies.
type Service struct {
	store Store
	trail audit.Trail
}

// New returns the Service over its ports. A nil trail records nothing.
func New(store Store, trail audit.Trail) *Service {
	if trail == nil {
		trail = audit.Discard
	}
	return &Service{store: store, trail: trail}
}

// ValidateTenant refuses a tenant id that is not one, with 400
// CS_VALIDATION_NAME.
func ValidateTenant(tenant string) error {
	if err := domain.ValidateTenant(tenant); err != nil {
		return cserrors.New(cserrors.CSValidationName, err.Error())
	}
	return nil
}

// Get returns the policy that applies to the functions of the tenant. The
// invoker runs the functions of a tenant without a policy with no tenant
// matcher at all, and so says the answer: the zero policy, not configured.
func (s *Service) Get(ctx context.Context, tenant string) (Applied, error) {
	if err := ValidateTenant(tenant); err != nil {
		return Applied{}, err
	}
	policy, err := s.store.GetEgressPolicy(ctx, tenant)
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return Applied{}, nil
	case err != nil:
		return Applied{}, err
	default:
		return Applied{Policy: policy, Configured: true}, nil
	}
}

// Put validates the policy and makes it the tenant's. The server stamps
// UpdatedAtMS, whatever the caller sent. The answer is the stored policy;
// when it cannot be read back after the write, which landed, it is the
// policy as put, without the stamp.
func (s *Service) Put(ctx context.Context, tenant string, policy domain.EgressPolicy) (Applied, error) {
	if err := ValidateTenant(tenant); err != nil {
		return Applied{}, err
	}
	policy.UpdatedAtMS = 0
	if err := rtegress.Validate(rtegress.Policy{
		AllowedHosts: policy.AllowedHosts,
		AllowedCIDRs: policy.AllowedCIDRs,
		DeniedHosts:  policy.DeniedHosts,
		DefaultDeny:  policy.DefaultDeny,
	}); err != nil {
		return Applied{}, cserrors.New(cserrors.CSValidationFailed, "invalid egress policy: "+err.Error())
	}
	if err := s.store.PutEgressPolicy(ctx, tenant, policy); err != nil {
		return Applied{}, err
	}
	stored, err := s.store.GetEgressPolicy(ctx, tenant)
	if err != nil {
		stored = policy
	}
	s.trail.Committed(ctx, audit.Change{
		Tenant:   tenant,
		Action:   "egress.policy.write",
		Resource: fmt.Sprintf("egress://%s", tenant),
		Detail: map[string]any{
			"allowed_hosts": len(stored.AllowedHosts),
			"allowed_cidrs": len(stored.AllowedCIDRs),
			"denied_hosts":  len(stored.DeniedHosts),
			"default_deny":  stored.DefaultDeny,
		},
	})
	return Applied{Policy: stored, Configured: true}, nil
}
