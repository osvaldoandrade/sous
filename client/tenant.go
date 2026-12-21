package client

import (
	"context"
	"iter"
	"net/http"
	"net/url"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// EgressService reads and replaces the outbound network policy of the
// client's tenant.
type EgressService struct{ c *Client }

// Get reads the egress policy that applies to the functions of the tenant:
// its own, or the empty policy, with Configured false, when it has none.
func (s *EgressService) Get(ctx context.Context, opts ...CallOption) (api.AppliedEgressPolicy, error) {
	var out api.AppliedEgressPolicy
	path, err := s.c.tenantPath("/egress-policy")
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, nil, &out, opts)
	return out, err
}

// Put replaces the egress policy of the tenant and returns it as stored. The
// server sets its UpdatedAtMS; the EgressPolicy of a Get can be put back.
func (s *EgressService) Put(ctx context.Context, policy api.EgressPolicy, opts ...CallOption) (api.AppliedEgressPolicy, error) {
	var out api.AppliedEgressPolicy
	path, err := s.c.tenantPath("/egress-policy")
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPut, path: path}, policy, &out, opts)
	return out, err
}

// AuditService reads the audit history of the client's tenant.
type AuditService struct{ c *Client }

// AuditListOptions select the events an audit list holds.
type AuditListOptions struct {
	ListOptions
	// Since keeps the events at or after it, when it is not zero.
	Since time.Time
	// Actor keeps the events of this principal, its sub.
	Actor string
	// Action keeps the events of this action, such as function.publish.
	Action string
}

func (o AuditListOptions) values() url.Values {
	q := url.Values{}
	setTime(q, "since", o.Since)
	setIf(q, "actor", o.Actor)
	setIf(q, "action", o.Action)
	return o.ListOptions.values(q)
}

// ListPage reads a page of the audit events of the tenant that opts select,
// newest first. A page can hold fewer items than its limit, or none, and
// still have a NextCursor.
func (s *AuditService) ListPage(ctx context.Context, opts AuditListOptions) (api.List[api.AuditEvent], error) {
	path, err := s.c.tenantPath("/audit")
	if err != nil {
		return api.List[api.AuditEvent]{Items: []api.AuditEvent{}}, err
	}
	return listPage[api.AuditEvent](ctx, s.c, path, opts.values(), ListOptions{})
}

// List yields every audit event of the tenant that opts select, newest first,
// from the page opts select on.
func (s *AuditService) List(ctx context.Context, opts AuditListOptions) iter.Seq2[api.AuditEvent, error] {
	return all(ctx, opts.ListOptions, func(ctx context.Context, o ListOptions) (api.List[api.AuditEvent], error) {
		opts.ListOptions = o
		return s.ListPage(ctx, opts)
	})
}

// SigningKeysService manages the Ed25519 keys the client's tenant signs its
// bundles with.
type SigningKeysService struct{ c *Client }

// Rotate makes a new key pair, which signs new versions from then on. The
// private key is in this answer only. The call is sent once, whatever its
// options: the server keeps no answer under an Idempotency-Key for it, so a
// repeated call would rotate twice.
func (s *SigningKeysService) Rotate(ctx context.Context, opts ...CallOption) (api.RotatedSigningKey, error) {
	var out api.RotatedSigningKey
	path, err := s.c.tenantPath("/signing-keys/rotate")
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPost, path: path, once: true}, nil, &out, opts)
	return out, err
}

// Active reads the public half of the active key. A tenant without a key is
// an *APIError CS_SIGNATURE_KEY_NOT_FOUND.
func (s *SigningKeysService) Active(ctx context.Context, opts ...CallOption) (api.SigningKey, error) {
	var out api.SigningKey
	path, err := s.c.tenantPath("/signing-keys/active")
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, nil, &out, opts)
	return out, err
}

// Revoke revokes a key of the tenant for good: every version it signed fails
// its verification from then on.
func (s *SigningKeysService) Revoke(ctx context.Context, kid string, opts ...CallOption) (api.SigningKey, error) {
	var out api.SigningKey
	path, err := s.c.tenantPath("/signing-keys/%s:revoke", kid)
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPost, path: path}, nil, &out, opts)
	return out, err
}
