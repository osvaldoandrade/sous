package client

import (
	"fmt"
	"net/url"
	"strings"
)

// segment escapes s as one segment of a path. A slash, a question mark, a
// hash, a colon, which separates the action of a route such as :invoke, and
// a segment of dots, which a server would resolve, are all escaped, so s
// never becomes another route.
func segment(s string) string {
	escaped := strings.ReplaceAll(url.PathEscape(s), ":", "%3A")
	if strings.Trim(escaped, ".") == "" {
		escaped = strings.ReplaceAll(escaped, ".", "%2E")
	}
	return escaped
}

// pathf returns format, whose verbs are all %s, with each arg escaped as one
// segment. An empty arg is an error: it would name another route.
func pathf(format string, args ...string) (string, error) {
	escaped := make([]any, len(args))
	for i, arg := range args {
		if arg == "" {
			return "", fmt.Errorf("%w: an empty name in %s", ErrInvalidArgument, format)
		}
		escaped[i] = segment(arg)
	}
	return fmt.Sprintf(format, escaped...), nil
}

// subpath escapes each segment of p, a path below a route, and keeps its
// slashes.
func subpath(p string) string {
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	for i, part := range parts {
		if part != "" {
			parts[i] = segment(part)
		}
	}
	return strings.Join(parts, "/")
}

// tenantPath returns the path of a route of the client's tenant:
// /v1/tenants/{tenant} followed by format, with args escaped.
func (c *Client) tenantPath(format string, args ...string) (string, error) {
	if c.tenant == "" {
		return "", ErrNoTenant
	}
	return pathf("/v1/tenants/%s"+format, append([]string{c.tenant}, args...)...)
}

// namespacePath returns the path of a route of the client's namespace:
// /v1/tenants/{tenant}/namespaces/{namespace} followed by format, with args
// escaped.
func (c *Client) namespacePath(format string, args ...string) (string, error) {
	if c.namespace == "" {
		return "", fmt.Errorf("%w: the client has no namespace", ErrInvalidArgument)
	}
	return c.tenantPath("/namespaces/%s"+format, append([]string{c.namespace}, args...)...)
}
