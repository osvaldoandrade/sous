package wasm

import "net/http"

// runnerOption changes a Runner for a test.
type runnerOption func(*Runner)

func disablePrivateIPCheck() runnerOption {
	return func(r *Runner) { r.allowPrivateIPCheck = false }
}

func withHTTPClient(c *http.Client) runnerOption {
	return func(r *Runner) {
		if c != nil {
			r.httpClient = c
		}
	}
}

// applyOptions applies opts to r and returns it.
func (r *Runner) applyOptions(opts ...runnerOption) *Runner {
	for _, opt := range opts {
		opt(r)
	}
	return r
}
