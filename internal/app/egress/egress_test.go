package egress

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// store keeps the policies, stamping them at 99, and counts its calls.
type store struct {
	policies map[string]domain.EgressPolicy
	readErr  error
	calls    int
}

func (s *store) GetEgressPolicy(_ context.Context, tenant string) (domain.EgressPolicy, error) {
	s.calls++
	if s.readErr != nil {
		return domain.EgressPolicy{}, s.readErr
	}
	p, ok := s.policies[tenant]
	if !ok {
		return p, domain.NotFound("egress policy")
	}
	return p, nil
}

func (s *store) PutEgressPolicy(_ context.Context, tenant string, p domain.EgressPolicy) error {
	s.calls++
	p.UpdatedAtMS = 99
	s.policies[tenant] = p
	return nil
}

type trail struct{ changes []audit.Change }

func (t *trail) Committed(_ context.Context, c audit.Change) { t.changes = append(t.changes, c) }

func code(err error) cserrors.Code {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		return csErr.Code
	}
	return ""
}

func TestATenantWithoutAPolicyConfiguredNone(t *testing.T) {
	svc := New(&store{policies: map[string]domain.EgressPolicy{}}, nil)
	applied, err := svc.Get(t.Context(), "acme")
	if err != nil || applied.Configured || applied.Policy.DefaultDeny || applied.Policy.AllowedHosts != nil {
		t.Fatalf("Get = %+v, %v", applied, err)
	}
	down := cserrors.New(cserrors.CSStorageUnavailable, "down")
	svc = New(&store{readErr: down}, nil)
	if _, err := svc.Get(t.Context(), "acme"); !errors.Is(err, down) {
		t.Fatalf("Get with the storage down = %v", err)
	}
}

func TestPutStampsStoresAndAudits(t *testing.T) {
	st, tr := &store{policies: map[string]domain.EgressPolicy{}}, &trail{}
	svc := New(st, tr)
	applied, err := svc.Put(t.Context(), "acme", domain.EgressPolicy{AllowedHosts: []string{"api.partner.com"}, DefaultDeny: true, UpdatedAtMS: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !applied.Configured || applied.Policy.UpdatedAtMS != 99 || !applied.Policy.DefaultDeny {
		t.Fatalf("Put = %+v", applied)
	}
	if st.calls != 2 {
		t.Fatalf("the storage was called %d times, want the write and its read", st.calls)
	}
	if len(tr.changes) != 1 || tr.changes[0].Resource != "egress://acme" || tr.changes[0].Detail["allowed_hosts"] != 1 || tr.changes[0].Detail["default_deny"] != true {
		t.Fatalf("audited %+v", tr.changes)
	}
	if got, _ := svc.Get(t.Context(), "acme"); !got.Configured || got.Policy.UpdatedAtMS != 99 {
		t.Fatalf("Get after the Put = %+v", got)
	}
}

// The write landed even when it cannot be read back: the answer is the
// policy as put, without the stamp the caller sent.
func TestAPutThatCannotBeReadBackAnswersThePolicyAsPut(t *testing.T) {
	st := &store{policies: map[string]domain.EgressPolicy{}}
	svc := New(st, nil)
	st.readErr = errors.New("read failed")
	applied, err := svc.Put(t.Context(), "acme", domain.EgressPolicy{DeniedHosts: []string{"x.test"}, UpdatedAtMS: 5})
	if err != nil || !applied.Configured || applied.Policy.UpdatedAtMS != 0 || len(applied.Policy.DeniedHosts) != 1 {
		t.Fatalf("Put = %+v, %v", applied, err)
	}
}

func TestPutRefusesAnInvalidPolicyOrTenant(t *testing.T) {
	st := &store{policies: map[string]domain.EgressPolicy{}}
	svc := New(st, nil)
	if _, err := svc.Put(t.Context(), "acme", domain.EgressPolicy{AllowedCIDRs: []string{"not-a-cidr"}}); code(err) != cserrors.CSValidationFailed {
		t.Fatalf("an invalid CIDR = %v", err)
	}
	if _, err := svc.Put(t.Context(), "INVALID", domain.EgressPolicy{}); code(err) != cserrors.CSValidationName {
		t.Fatalf("an invalid tenant = %v", err)
	}
	if _, err := svc.Get(t.Context(), "INVALID"); code(err) != cserrors.CSValidationName {
		t.Fatalf("reading an invalid tenant = %v", err)
	}
	if st.calls != 0 {
		t.Fatalf("the storage was called %d times for refused requests", st.calls)
	}
}
