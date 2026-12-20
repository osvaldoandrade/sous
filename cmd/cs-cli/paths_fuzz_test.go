package main

import (
	"net/url"
	"testing"
)

// Whatever path cs http invoke is given, a URL it accepts has the scheme, the
// host and the user information of the API URL, so the session's token goes
// nowhere else.
func FuzzResolveAPIPathStaysOnTheAPIHost(f *testing.F) {
	for _, seed := range []string{
		"/v1/auth/whoami", "v1/x", "@other.example/x", "//other.example/x",
		"https://other.example/x", `\\other.example\x`, "/%2e%2e/%2f/x", "/a?b=c#d",
		"/../../x", "http:other.example", "/x@other.example:1/y", "?q", "#f", "",
	} {
		f.Add(seed)
	}
	const apiURL = "https://api.example:8443/base"
	base, err := url.Parse(apiURL)
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, path string) {
		u, err := resolveAPIPath(apiURL, path)
		if err != nil {
			return
		}
		if u.Scheme != base.Scheme || u.Host != base.Host || u.User != nil {
			t.Fatalf("path %q resolved to %s, away from %s", path, u, apiURL)
		}
		parsed, err := url.Parse(u.String())
		if err != nil || parsed.Scheme != base.Scheme || parsed.Host != base.Host || parsed.User != nil {
			t.Fatalf("path %q resolved to %s, which reads back away from %s (%v)", path, u, apiURL, err)
		}
	})
}
