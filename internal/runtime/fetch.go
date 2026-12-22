package runtime

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"strings"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// FetchTimeout is how long one cs.http.fetch may take: the http.timeoutMs of
// the manifest, or less when the call asks for less with its own timeoutMs.
// A call cannot ask for more. The deadline of the function bounds it as well,
// through the context the request is made with, so a fetch never outlives
// the function that made it.
func FetchTimeout(manifestMS, requestedMS int) time.Duration {
	ms := manifestMS
	if requestedMS > 0 && requestedMS < ms {
		ms = requestedMS
	}
	return time.Duration(ms) * time.Millisecond
}

// FetchClient returns client set up for one cs.http.fetch. Every redirect
// target is checked with checkHost, and every request it follows carries the
// parent activation only where it may go (observability.InjectParentHeader):
// a redirect from the gateway to another host does not take it along. The
// caller applies InjectParentHeader to the first request itself, after the
// function's headers.
func FetchClient(client *http.Client, checkHost func(hostname string) error) *http.Client {
	c := egress.WithRedirectCheck(client, checkHost)
	checkRedirect := c.CheckRedirect
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if err := checkRedirect(req, via); err != nil {
			return err
		}
		observability.InjectParentHeader(req.Context(), req)
		return nil
	}
	return c
}

// HostCheck returns the check that every runtime applies to the host of a
// cs.http.fetch request, and again to every redirect target: the tenant's
// egress policy on ctx first, so that its denial surfaces as CS_EGRESS_DENIED
// rather than the generic capability denial; then the manifest's
// http.allowHosts; then, when denyPrivate is set, the blocked-address check.
// The egress policy only widens what is denied, never what is allowed. The
// connection itself is checked again at dial time (egress.DialControl).
func HostCheck(ctx context.Context, allowHosts []string, denyPrivate bool) func(hostname string) error {
	matcher := EgressMatcherFromContext(ctx)
	return func(hostname string) error {
		if matcher != nil && !matcher.Allowed(hostname) {
			return cserrors.New(cserrors.CSEgressDenied, "egress denied: "+matcher.DenyReason(hostname))
		}
		if !hostAllowed(allowHosts, hostname) {
			return cserrors.New(cserrors.CSRuntimeCapDenied, "http host not allowed")
		}
		if denyPrivate {
			denied, err := egress.HostBlocked(ctx, hostname)
			if err != nil {
				return err
			}
			if denied {
				return cserrors.New(cserrors.CSRuntimeCapDenied, "private ip denied")
			}
		}
		return nil
	}
}

// hostAllowed reports whether host is in allowHosts, whatever its case.
func hostAllowed(allowHosts []string, host string) bool {
	for _, h := range allowHosts {
		if strings.EqualFold(host, h) {
			return true
		}
	}
	return false
}

// ReadFetchResponse reads resp into what a function gets back from
// cs.http.fetch: its status, its headers by their lower-case names, and its
// body in base64. A body larger than egress.MaxResponseBodyBytes fails the
// fetch instead of being held in memory.
func ReadFetchResponse(resp *http.Response) (FetchResponse, error) {
	body, err := io.ReadAll(io.LimitReader(resp.Body, egress.MaxResponseBodyBytes+1))
	if err != nil {
		return FetchResponse{}, fetchFailure(err)
	}
	if len(body) > egress.MaxResponseBodyBytes {
		return FetchResponse{}, cserrors.New(cserrors.CSRuntimeCapDenied, "http response body exceeds the host limit")
	}
	headers := map[string]string{}
	for k, values := range resp.Header {
		if len(values) > 0 {
			headers[strings.ToLower(k)] = strings.Join(values, ",")
		}
	}
	return FetchResponse{
		Status:          resp.StatusCode,
		Headers:         headers,
		Body:            base64.StdEncoding.EncodeToString(body),
		IsBase64Encoded: true,
	}, nil
}
