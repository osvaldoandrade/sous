package main

import (
	"fmt"
	"net/url"
)

// endpoint returns the URL of a route of the API under apiURL. Each value of
// names fills one %s of route as a single escaped path segment, so a name
// cannot add a segment, a query or a fragment to the route.
func endpoint(apiURL, route string, names ...string) (string, error) {
	escaped := make([]any, len(names))
	for i, name := range names {
		switch name {
		case "", ".", "..":
			return "", usageError(fmt.Sprintf("%q cannot be a name in a path of the API", name))
		}
		escaped[i] = url.PathEscape(name)
	}
	u, err := resolveAPIPath(apiURL, fmt.Sprintf(route, escaped...))
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

// resolveAPIPath returns the URL of path, a path of the API with an optional
// query, below apiURL. The result always has the scheme, the host and the
// user information of apiURL: a path that names another host, such as
// //host/x or https://host/x, is refused.
func resolveAPIPath(apiURL, path string) (*url.URL, error) {
	base, err := url.Parse(apiURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" {
		return nil, newClientError(fmt.Sprintf("the session's API URL %q is not an http or https URL", apiURL),
			"run `cs auth login --api-url <url>` again", err)
	}
	ref, err := url.Parse(path)
	switch {
	case err != nil:
		return nil, newClientError(fmt.Sprintf("%q is not a path of the API", path), "pass a path such as /v1/auth/whoami", err)
	case ref.Scheme != "" || ref.Host != "" || ref.User != nil || ref.Opaque != "":
		return nil, usageError(fmt.Sprintf("%q names a host: pass a path of the API, such as /v1/auth/whoami", path))
	case ref.Path == "":
		return nil, usageError("a path of the API is required, such as /v1/auth/whoami")
	}
	if base.Path == "" {
		// JoinPath keeps a path relative when the base has none.
		base.Path, base.RawPath = "/", ""
	}
	u := base.JoinPath(ref.EscapedPath()) //nolint:gosec // G125: the user names the path to request of their own API; the host stays that of apiURL
	u.RawQuery, u.Fragment, u.RawFragment = ref.RawQuery, "", ""
	// JoinPath keeps the scheme, the host and the user information of base;
	// FuzzResolveAPIPathStaysOnTheAPIHost holds it to that.
	return u, nil
}
