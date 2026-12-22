package observability

import (
	"context"
	"net/http"
	"strings"
)

// ParentActivationHeader is the request header used to propagate the
// activation ID of the calling function into the gateway when a `cs`
// function invokes another `cs` function (HTTP fan-out or codeQ enqueue).
// The receiving gateway stamps the parsed value into the new activation's
// ParentActivationID so the control plane can later materialize an agent
// decision tree. See wiki/Operators-Observability.md.
const ParentActivationHeader = "X-CS-Parent-Activation"

type parentActivationKey struct{}

// WithParent returns a context carrying the parent activation ID. Pass the
// returned context down into outbound HTTP / codeQ paths so the runtime
// egress shim can inject the X-CS-Parent-Activation header without each
// call site threading the value through manually.
func WithParent(ctx context.Context, activationID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if activationID == "" {
		return ctx
	}
	return context.WithValue(ctx, parentActivationKey{}, activationID)
}

// ParentFrom returns the parent activation ID previously stored in ctx by
// WithParent. Returns the empty string when no parent has been set — the
// signal for "this is a root activation".
func ParentFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(parentActivationKey{}).(string)
	return v
}

type parentHostsKey struct{}

// WithParentHosts returns a context whose outbound requests may carry the
// parent activation to hosts: the names under which functions reach the
// installation's own HTTP gateway (cs_invoker_pool.parent_activation_hosts).
// Without it the header goes nowhere.
func WithParentHosts(ctx context.Context, hosts []string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(hosts) == 0 {
		return ctx
	}
	return context.WithValue(ctx, parentHostsKey{}, append([]string(nil), hosts...))
}

// parentHostAllowed reports whether a request to hostname may carry the
// parent activation of ctx. Host names are compared without regard to case.
func parentHostAllowed(ctx context.Context, hostname string) bool {
	if ctx == nil {
		return false
	}
	hosts, _ := ctx.Value(parentHostsKey{}).([]string)
	for _, host := range hosts {
		if strings.EqualFold(host, hostname) {
			return true
		}
	}
	return false
}

// InjectParentHeader makes an outbound request carry ParentActivationHeader
// exactly when it goes to the installation's gateway: when ctx carries a
// parent activation (WithParent) and the request's host is one set with
// WithParentHosts. The value is then always the parent activation of ctx.
// To any other host the header is removed, whoever set it, so that the
// activations of a tenant are not told to third parties. Call it after the
// function's own headers are set, and again for every redirect. Safe to call
// with a nil request or context.
//
// The request to the gateway also carries the W3C trace context of ctx
// (traceparent, tracestate), when the invocation is traced, in place of
// what the function set. No other request gets it from the platform: a
// redirect from the gateway to another host drops it. What a function sets
// itself for another host is left alone.
func InjectParentHeader(ctx context.Context, req *http.Request) {
	if req == nil || req.URL == nil {
		return
	}
	parent := ParentFrom(ctx)
	if parent == "" || !parentHostAllowed(ctx, req.URL.Hostname()) {
		req.Header.Del(ParentActivationHeader)
		dropTrace(ctx, req.Header)
		return
	}
	req.Header.Set(ParentActivationHeader, parent)
	injectTrace(ctx, req.Header)
}
