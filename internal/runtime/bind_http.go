package runtime

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
)

// bindHTTP exposes cs.http.fetch.
//
// The tenant's egress policy is the one on ctx, current when the invocation
// was dispatched. Without one, the manifest's http.allowHosts list and the
// private-address block are the only guardrails, as in v0.1 (roadmap E6.02).
func (r *Runner) bindHTTP(ctx context.Context, rt *goja.Runtime, csObj *goja.Object, caps domain.ManifestHTTPCaps) error {
	httpObj := rt.NewObject()
	if err := httpObj.Set("fetch", func(call goja.FunctionCall) goja.Value {
		ret, err := r.fetch(ctx, rt, caps, call)
		if err != nil {
			panic(rt.NewGoError(err))
		}
		return rt.ToValue(ret)
	}); err != nil {
		return err
	}
	return csObj.Set("http", httpObj)
}

// fetch makes the request of one cs.http.fetch call and returns the response
// as the function gets it.
func (r *Runner) fetch(ctx context.Context, rt *goja.Runtime, caps domain.ManifestHTTPCaps, call goja.FunctionCall) (map[string]any, error) {
	rawURL := call.Argument(0).String()
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	checkHost := HostCheck(ctx, caps.AllowHosts, r.allowPrivateIPCheck)
	if err := checkHost(u.Hostname()); err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, cserrors.New(cserrors.CSRuntimeCapDenied, "http scheme not allowed")
	}

	opts := readFetchOptions(rt, call.Argument(1))
	reqCtx, cancel := context.WithTimeout(ctx, FetchTimeout(caps.TimeoutMS, opts.timeoutMS))
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, opts.method, rawURL, strings.NewReader(opts.body))
	if err != nil {
		return nil, err
	}
	for k, v := range opts.headers {
		req.Header.Set(k, v)
	}
	// X-CS-Parent-Activation lets the installation's gateway link the
	// activation a call starts to this one. It goes to the gateway's hosts
	// only (cs_invoker_pool.parent_activation_hosts, stamped on ctx with the
	// activation by the invoker), redirects included, and never to another
	// host, whoever set it. See wiki/Operators-Observability.md.
	observability.InjectParentHeader(req, ctx)
	resp, err := FetchClient(r.httpClient, checkHost).Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	return ReadFetchResponse(resp)
}

// fetchOptions are the options of one cs.http.fetch call. A function may pass
// any of them, or none.
type fetchOptions struct {
	method  string
	headers map[string]string
	body    string
	// timeoutMS is what the call asked for; zero when it asked for nothing.
	timeoutMS int
}

// readFetchOptions reads the options argument of cs.http.fetch. What is
// missing, undefined or null keeps its default: GET, no headers, no body.
func readFetchOptions(rt *goja.Runtime, arg goja.Value) fetchOptions {
	opts := fetchOptions{method: http.MethodGet, headers: map[string]string{}}
	if !present(arg) {
		return opts
	}
	obj := arg.ToObject(rt)
	if m := obj.Get("method"); present(m) {
		opts.method = strings.ToUpper(m.String())
	}
	if b := obj.Get("body"); present(b) {
		opts.body = b.String()
	}
	if h := obj.Get("headers"); present(h) {
		if exported, ok := h.Export().(map[string]any); ok {
			for k, v := range exported {
				opts.headers[k] = fmt.Sprintf("%v", v)
			}
		}
	}
	if t := obj.Get("timeoutMs"); present(t) {
		opts.timeoutMS = int(t.ToInteger())
	}
	return opts
}

// present reports whether v holds a value. goja gives nil for a property an
// object does not have, which is neither undefined nor null.
func present(v goja.Value) bool {
	return v != nil && !goja.IsUndefined(v) && !goja.IsNull(v)
}
