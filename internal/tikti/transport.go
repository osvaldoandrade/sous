package tikti

import (
	"net/http"
	"time"
)

// IdleConnTimeout is how long a client of a service of the platform keeps a
// connection that has nothing to do. It is less than the minute the
// invoker's server keeps one, so that the client closes it first: a request
// that goes out on a connection as the server closes it fails, and one that
// cannot be sent again, as an invocation cannot, fails its caller.
const IdleConnTimeout = 30 * time.Second

// NewTransport returns the transport of a client that reaches the configured
// addresses of the platform's services: Tikti, codeQ, an invoker that runs
// apart. It keeps up to maxIdleConnsPerHost idle connections to each host,
// for the next requests to reuse, and sets no smaller bound on all of them:
// such a client reaches the few hosts of the configuration, so the bound per
// host is what bounds it.
func NewTransport(maxIdleConnsPerHost int) *http.Transport {
	defaults, _ := http.DefaultTransport.(*http.Transport)
	transport := defaults.Clone()
	transport.MaxIdleConnsPerHost = maxIdleConnsPerHost
	transport.MaxIdleConns = 0
	transport.IdleConnTimeout = IdleConnTimeout
	return transport
}
