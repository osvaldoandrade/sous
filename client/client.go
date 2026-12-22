package client

import (
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"time"
)

// DefaultNamespace is the namespace of a client whose Options name none.
const DefaultNamespace = "default"

// modulePath is the module of this package, whose version the User-Agent
// names.
const modulePath = "github.com/osvaldoandrade/sous"

// Options configure a Client.
type Options struct {
	// BaseURL is the URL of the control plane, cs_control.http.addr, such as
	// http://localhost:8080. It is required.
	BaseURL string
	// GatewayURL is the URL of the HTTP gateway, cs_http_gateway.http.addr,
	// which Invocations.HTTP calls. It is BaseURL when empty.
	GatewayURL string
	// Tenant is the tenant of every call that names one, which must be the
	// tenant of the token. A client without one can still read Health, Info
	// and Auth, to learn the tenant from Auth.Whoami; WithTenant then returns
	// a client of it.
	Tenant string
	// Namespace is the namespace of the calls that name one; DefaultNamespace
	// when empty.
	Namespace string
	// TokenSource gives the bearer token of each call. Without one, calls go
	// without a token, as Health, Info and Auth.Provider may.
	TokenSource TokenSource
	// HTTPClient sends the requests. When nil the client makes one of its
	// own, shared with no other code, which follows no redirects. Calls end
	// with their context: give each a deadline, since a synchronous
	// invocation lasts as long as its function.
	HTTPClient *http.Client
	// Retry is the retry policy; its zero value is the default policy.
	Retry RetryPolicy
	// UserAgent is put before sous-go/<version> in the User-Agent header.
	UserAgent string
}

// Client calls the v1 API of Sous. Its services group the calls by resource,
// as in c.Functions.Create(ctx, req). A Client is safe for concurrent use,
// and so are the copies that WithTenant and WithNamespace return, which share
// its HTTP client, token source and retry policy.
type Client struct {
	// Health tells whether the control plane is alive and ready.
	Health *HealthService
	// Info tells what the server is and can do.
	Info *InfoService
	// Auth tells where to get a token and how the server reads it.
	Auth *AuthService
	// Namespaces lists the namespaces of the tenant.
	Namespaces *NamespacesService
	// Functions manages the functions of the namespace and their drafts.
	Functions *FunctionsService
	// Versions publishes and reads the versions of a function.
	Versions *VersionsService
	// Aliases points the aliases of a function at its versions.
	Aliases *AliasesService
	// Invocations runs functions.
	Invocations *InvocationsService
	// Activations reads the runs of functions.
	Activations *ActivationsService
	// Logs reads and follows the logs of activations.
	Logs *LogsService
	// Schedules manages the schedules of the namespace.
	Schedules *SchedulesService
	// Workers manages the Cadence worker bindings of the namespace.
	Workers *WorkersService
	// Subscriptions manages the codeQ subscriptions of the namespace.
	Subscriptions *SubscriptionsService
	// Egress reads and replaces the egress policy of the tenant.
	Egress *EgressService
	// Audit reads the audit history of the tenant.
	Audit *AuditService
	// SigningKeys manages the signing keys of the tenant.
	SigningKeys *SigningKeysService

	t         *transport
	tenant    string
	namespace string
}

// New returns a client of the control plane at opts.BaseURL.
func New(opts Options) (*Client, error) {
	if opts.BaseURL == "" {
		return nil, fmt.Errorf("%w: Options.BaseURL is required", ErrInvalidArgument)
	}
	if err := checkBaseURL("Options.BaseURL", opts.BaseURL); err != nil {
		return nil, err
	}
	gateway := opts.GatewayURL
	if gateway == "" {
		gateway = opts.BaseURL
	} else if err := checkBaseURL("Options.GatewayURL", gateway); err != nil {
		return nil, err
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Transport:     newTransport(),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	namespace := opts.Namespace
	if namespace == "" {
		namespace = DefaultNamespace
	}
	t := &transport{
		baseURL:    strings.TrimRight(opts.BaseURL, "/"),
		gatewayURL: strings.TrimRight(gateway, "/"),
		http:       hc,
		tokens:     opts.TokenSource,
		retry:      opts.Retry,
		userAgent:  userAgent(opts.UserAgent),
		now:        time.Now,
		sleep:      sleep,
		// The jitter of a backoff needs no cryptographic randomness.
		jitter: rand.Int64N, //nolint:gosec // G404: see above
	}
	return newClient(t, opts.Tenant, namespace), nil
}

// checkBaseURL reports whether raw is an http or https URL with a host, to
// which the paths of the routes are appended: it has no query or fragment.
func checkBaseURL(what, raw string) error {
	if err := checkURL(what, raw); err != nil {
		return err
	}
	if u, _ := url.Parse(raw); u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return fmt.Errorf("%w: %s must have no query or fragment, not %q", ErrInvalidArgument, what, raw)
	}
	return nil
}

// newClient returns a client of tenant and namespace over t, with its
// services.
func newClient(t *transport, tenant, namespace string) *Client {
	c := &Client{t: t, tenant: tenant, namespace: namespace}
	c.Health = &HealthService{c: c}
	c.Info = &InfoService{c: c}
	c.Auth = &AuthService{c: c}
	c.Namespaces = &NamespacesService{c: c}
	c.Functions = &FunctionsService{c: c}
	c.Versions = &VersionsService{c: c}
	c.Aliases = &AliasesService{c: c}
	c.Invocations = &InvocationsService{c: c}
	c.Activations = &ActivationsService{c: c}
	c.Logs = &LogsService{c: c}
	c.Schedules = &SchedulesService{c: c}
	c.Workers = &WorkersService{c: c}
	c.Subscriptions = &SubscriptionsService{c: c}
	c.Egress = &EgressService{c: c}
	c.Audit = &AuditService{c: c}
	c.SigningKeys = &SigningKeysService{c: c}
	return c
}

// WithTenant returns a copy of the client whose calls are of tenant.
func (c *Client) WithTenant(tenant string) *Client { return newClient(c.t, tenant, c.namespace) }

// WithNamespace returns a copy of the client whose calls are of namespace.
func (c *Client) WithNamespace(namespace string) *Client {
	return newClient(c.t, c.tenant, namespace)
}

// Tenant returns the tenant of the client's calls.
func (c *Client) Tenant() string { return c.tenant }

// Namespace returns the namespace of the client's calls.
func (c *Client) Namespace() string { return c.namespace }

// BaseURL returns the URL of the control plane.
func (c *Client) BaseURL() string { return c.t.baseURL }

// GatewayURL returns the URL of the HTTP gateway.
func (c *Client) GatewayURL() string { return c.t.gatewayURL }

// newTransport returns an HTTP transport of the client's own, with the
// settings of http.DefaultTransport.
func newTransport() *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// userAgent is the User-Agent of the client: prefix, if any, then
// sous-go/<version>.
func userAgent(prefix string) string {
	own := "sous-go/" + Version()
	if prefix = strings.TrimSpace(prefix); prefix != "" {
		return prefix + " " + own
	}
	return own
}

// Version returns the version of the module this package was built from,
// such as v1.2.3, or devel for a build that is not of a release.
func Version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "devel"
	}
	if info.Main.Path == modulePath {
		return released(info.Main.Version)
	}
	for _, dep := range info.Deps {
		if dep.Path != modulePath {
			continue
		}
		if dep.Replace != nil {
			return released(dep.Replace.Version)
		}
		return released(dep.Version)
	}
	return "devel"
}

func released(version string) string {
	if version == "" || version == "(devel)" {
		return "devel"
	}
	return version
}
