package invoker

import (
	"context"
	"errors"
	"strings"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/hostservices"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// resolveSecrets fetches the values the version's configuration names. A
// missing secret fails the activation with CS_SECRET_NOT_FOUND before user
// code runs. See wiki/Operators-Security.md "Secrets".
func (e *Executor) resolveSecrets(ctx context.Context, req domain.InvocationRequest, refs []string) (map[string]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if e.secretsProvider == nil {
		return nil, cserrors.New(cserrors.CSSecretUnavailable, "secrets provider not configured")
	}
	out := make(map[string]string, len(refs))
	for _, raw := range refs {
		ref, err := secrets.ParseRef(raw)
		if err != nil {
			return nil, cserrors.Wrap(cserrors.CSValidationFailed, "invalid secret reference", err)
		}
		value, err := e.secretsProvider.Get(ctx, req.Tenant, ref)
		if err != nil {
			var cserr *cserrors.CSError
			if errors.As(err, &cserr) {
				return nil, cserr
			}
			return nil, cserrors.Wrap(cserrors.CSSecretUnavailable, "secret resolution failed for "+ref.Name, err)
		}
		out[ref.Name] = value
	}
	return out, nil
}

// loadEgressPolicy returns the tenant's egress allowlist, nil when the tenant
// has none, and a policy that denies everything when the tenant has one that
// cannot be read or compiled. The policy is compiled once and kept by the
// cache of the process, which forgets it when this process puts another and
// trusts it for its TTL otherwise; one that could not be read is not kept.
// See wiki/Operators-Security.md "Network egress".
func (e *Executor) loadEgressPolicy(ctx context.Context, tenant string) *egress.Policy {
	if e == nil || e.store == nil || strings.TrimSpace(tenant) == "" {
		return nil
	}
	policy, err := invocation.Load(ctx, e.egressPolicies, tenant, func(ctx context.Context) (*egress.Policy, error) {
		return e.readEgressPolicy(ctx, tenant)
	})
	if err != nil {
		if e.logger != nil {
			e.logger.Warn(ctx, "egress policy unreadable, denying all egress tenant="+tenant+": "+err.Error())
		}
		return hostservices.DenyAllEgress()
	}
	return policy
}

// readEgressPolicy reads the tenant's egress allowlist from the store and
// compiles it, as loadEgressPolicy returns it. It fails only when the policy
// cannot be read.
func (e *Executor) readEgressPolicy(ctx context.Context, tenant string) (*egress.Policy, error) {
	var apiPolicy domain.EgressPolicy
	err := e.reading.Budget.Read(ctx, func(ctx context.Context) (err error) {
		apiPolicy, err = e.store.GetEgressPolicy(ctx, tenant)
		return err
	})
	if errors.Is(err, domain.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	policy, invalid := hostservices.Egress(apiPolicy)
	if invalid != nil && e.logger != nil {
		e.logger.Warn(ctx, "egress policy invalid, denying all egress tenant="+tenant+": "+invalid.Error())
	}
	return policy, nil
}
