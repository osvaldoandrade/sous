package client

import (
	"context"
	"iter"
	"net/http"

	"github.com/osvaldoandrade/sous/api"
)

// HealthService tells whether the control plane is alive and ready. Its calls
// send no token.
type HealthService struct{ c *Client }

// Live reads GET /healthz, which answers as long as the process serves HTTP:
// its Status is api.StatusOK.
func (s *HealthService) Live(ctx context.Context, opts ...CallOption) (api.Status, error) {
	var out api.Status
	err := s.c.t.doJSON(ctx, &call{method: http.MethodGet, path: "/healthz", public: true}, nil, &out, opts)
	return out, err
}

// Ready reads GET /readyz: its Status is api.StatusReady when the storage and
// the queue answer, and the error is an *APIError with status 503 when one
// does not.
func (s *HealthService) Ready(ctx context.Context, opts ...CallOption) (api.Status, error) {
	var out api.Status
	err := s.c.t.doJSON(ctx, &call{method: http.MethodGet, path: "/readyz", public: true}, nil, &out, opts)
	return out, err
}

// InfoService tells what the server is and can do.
type InfoService struct{ c *Client }

// Get reads GET /v1/info, which sends no token: the release of the server,
// the version of the API it speaks, its limits and its features. A client
// reads it to negotiate before it sends anything else.
func (s *InfoService) Get(ctx context.Context, opts ...CallOption) (api.Info, error) {
	var out api.Info
	err := s.c.t.doJSON(ctx, &call{method: http.MethodGet, path: "/v1/info", public: true}, nil, &out, opts)
	return out, err
}

// AuthService tells where to get an access token and how the server reads it.
type AuthService struct{ c *Client }

// Provider reads GET /v1/auth/provider, which sends no token: the identity
// provider of the installation, its token URL and the audience of its
// tokens.
func (s *AuthService) Provider(ctx context.Context, opts ...CallOption) (api.LoginInfo, error) {
	var out api.LoginInfo
	err := s.c.t.doJSON(ctx, &call{method: http.MethodGet, path: "/v1/auth/provider", public: true}, nil, &out, opts)
	return out, err
}

// Whoami reads GET /v1/auth/whoami: whose the token is, its tenant, its roles
// and when it expires. It is how a client proves that a login worked.
func (s *AuthService) Whoami(ctx context.Context, opts ...CallOption) (api.Whoami, error) {
	var out api.Whoami
	err := s.c.t.get(ctx, "/v1/auth/whoami", nil, &out, opts)
	return out, err
}

// NamespacesService lists the namespaces of the tenant.
type NamespacesService struct{ c *Client }

// ListPage reads a page of the namespaces of the tenant that hold a function,
// by name.
func (s *NamespacesService) ListPage(ctx context.Context, opts ListOptions) (api.List[api.Namespace], error) {
	path, err := s.c.tenantPath("/namespaces")
	if err != nil {
		return api.List[api.Namespace]{Items: []api.Namespace{}}, err
	}
	return listPage[api.Namespace](ctx, s.c, path, nil, opts)
}

// List yields every namespace of the tenant that holds a function, from the
// page opts selects on.
func (s *NamespacesService) List(ctx context.Context, opts ListOptions) iter.Seq2[api.Namespace, error] {
	return all(ctx, opts, s.ListPage)
}
