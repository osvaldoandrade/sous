package runtime

import (
	"net/http"
	"time"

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
		observability.InjectParentHeader(req, req.Context())
		return nil
	}
	return c
}
