package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// authTimeout bounds the requests of a login and of the renewal of a token.
const authTimeout = 15 * time.Second

// session is a client of the SDK for the target of a command, with the
// tokens of its profile.
type session struct {
	*client.Client
	target target
	tokens *profile.Tokens
}

// session returns the client of a command that needs a login.
func (c *cli) session() (*session, error) {
	t, err := c.loggedIn()
	if err != nil {
		return nil, err
	}
	tokens := c.profiles().Tokens(t.Name, t.Profile, t.Credential, profile.Renewal{
		Exchange: c.exchange,
		Now:      c.app.Now,
		Warn: func(err error) {
			_, _ = fmt.Fprintln(c.app.Stderr, "warning: could not store the renewed token:", err)
		},
	})
	cl, err := c.newClient(t.Profile, t.Profile.Tenant, tokens)
	if err != nil {
		return nil, err
	}
	return &session{Client: cl, target: t, tokens: tokens}, nil
}

// newClient returns a client of the SDK for p, of tenant, whose calls carry
// the tokens of source, or none when it is nil.
func (c *cli) newClient(p profile.Profile, tenant string, source client.TokenSource) (*client.Client, error) {
	opts := client.Options{
		BaseURL:    p.APIURL,
		GatewayURL: p.GatewayURL,
		Tenant:     tenant,
		Namespace:  p.Namespace,
		HTTPClient: c.app.HTTPClient,
		UserAgent:  "cs/" + c.app.Version.Version,
	}
	if source != nil {
		opts.TokenSource = source
	}
	cl, err := client.New(opts)
	if err != nil {
		return nil, failure.Wrap(err, "the profile cannot be used: "+err.Error(), "log in again with cs auth login --api-url <url>")
	}
	return cl, nil
}

// exchange trades the API key of a profile for an access token at tokenURL,
// with the API key source of the SDK.
func (c *cli) exchange(ctx context.Context, tokenURL, apiKey string) (string, time.Time, error) {
	if host, plain := withoutTLS(tokenURL); plain {
		_, _ = fmt.Fprintf(c.app.Stderr, "warning: the API key goes to %s without TLS\n", host)
	}
	source, err := client.NewAPIKeySource(apiKey, client.APIKeyOptions{
		TokenURL:   tokenURL,
		HTTPClient: c.app.HTTPClient,
		UserAgent:  "cs/" + c.app.Version.Version,
	})
	if err != nil {
		return "", time.Time{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, authTimeout)
	defer cancel()
	token, err := source.Token(ctx)
	if err != nil {
		return "", time.Time{}, explainExchange(tokenURL, err)
	}
	// The source keeps when its token expires to itself; Tokens reads it
	// from the token.
	return token, time.Time{}, nil
}

// explainExchange is the failure of an exchange of an API key: a refusal
// stays one, and anything else is a Tikti out of reach.
func explainExchange(tokenURL string, err error) error {
	if errors.Is(err, client.ErrAPIKeyRefused) {
		return explain(err)
	}
	return &failure.Error{
		Kind:    failure.Unavailable,
		Message: "could not get an access token from Tikti at " + origin(tokenURL),
		Hint:    "check that Tikti is reachable, then repeat the command",
		Err:     err,
	}
}

// withoutTLS reports whether requests to rawURL cross the network in the
// clear, and to which host: an http URL whose host is not of this machine.
func withoutTLS(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "http" {
		return "", false
	}
	host := u.Hostname()
	if ip := net.ParseIP(host); host == "localhost" || ip != nil && ip.IsLoopback() {
		return "", false
	}
	return u.Host, true
}

// origin is the scheme and the host of a URL.
func origin(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw
	}
	return u.Scheme + "://" + u.Host
}
