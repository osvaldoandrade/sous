package client

import (
	"fmt"
	"net/url"
	"strings"
)

// segment escapes s as one segment of a path. A slash, a question mark, a
// hash and a colon, which separates the action of a route such as :invoke,
// are all escaped, so s never becomes another route. The segments "." and
// "..", which no escape keeps a URL from resolving, are refused by notDots
// before.
func segment(s string) string {
	return strings.ReplaceAll(url.PathEscape(s), ":", "%3A")
}

// notDots refuses s as a segment of a path when it is "." or "..": a URL
// resolves such a segment against the path before it, escaped or not, so the
// call would reach another route.
func notDots(s, in string) error {
	if s == "." || s == ".." {
		return fmt.Errorf("%w: %q cannot be a segment of %s: a URL resolves it to another route", ErrInvalidArgument, s, in)
	}
	return nil
}

// pathf returns format, whose verbs are all %s, with each arg escaped as one
// segment. An arg that is empty, "." or ".." is an error: it would name
// another route.
func pathf(format string, args ...string) (string, error) {
	escaped := make([]any, len(args))
	for i, arg := range args {
		if arg == "" {
			return "", fmt.Errorf("%w: an empty name in %s", ErrInvalidArgument, format)
		}
		if err := notDots(arg, format); err != nil {
			return "", err
		}
		escaped[i] = segment(arg)
	}
	return fmt.Sprintf(format, escaped...), nil
}

// subpath escapes each segment of p, a path below a route, and keeps its
// slashes. A segment "." or ".." is an error: it would climb out of the
// route.
func subpath(p string) (string, error) {
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	for i, part := range parts {
		if err := notDots(part, "the path "+p); err != nil {
			return "", err
		}
		parts[i] = segment(part)
	}
	return strings.Join(parts, "/"), nil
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
