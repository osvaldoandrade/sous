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
// tokens of its credential.
type session struct {
	*client.Client
	target target
	tokens tokenSource
}

// tokenSource gives a session its tokens: the TokenRefresher of its client,
// which also says when the token it gives expires.
type tokenSource interface {
	client.TokenRefresher
	// AccessToken returns the token of Token with when it expires: the zero
	// time when nothing says.
	AccessToken(ctx context.Context) (client.AccessToken, error)
}

// session returns the client of a command that needs a login. Without a
// tenant, which a variable or the profile gives, it asks the control plane
// for the tenant of the token.
func (c *cli) session(ctx context.Context) (*session, error) {
	t, err := c.loggedIn(ctx)
	if err != nil {
		return nil, err
	}
	tokens, err := c.tokens(t)
	if err != nil {
		return nil, err
	}
	if t.Profile.Tenant == "" {
		anonymous, err := c.newClient(t.Profile, "", tokens)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(ctx, authTimeout)
		defer cancel()
		who, err := anonymous.Auth.Whoami(ctx)
		if err != nil {
			return nil, err
		}
		t.Profile.Tenant = who.Tenant
	}
	cl, err := c.newClient(t.Profile, t.Profile.Tenant, tokens)
	if err != nil {
		return nil, err
	}
	return &session{Client: cl, target: t, tokens: tokens}, nil
}

// tokens returns the tokens of the credential of t. Those of a profile are
// renewed with its API key and stored; those of CS_CREDENTIAL are kept in
// memory, and CS_TOKEN is used as it is.
func (c *cli) tokens(t target) (tokenSource, error) {
	switch t.CredentialFrom {
	case EnvCredential:
		opts := client.APIKeyOptions{
			HTTPClient: c.app.HTTPClient, UserAgent: "cs/" + c.app.Version.Version, TokenURL: t.Profile.TokenURL, Now: c.app.Now,
		}
		if opts.TokenURL == "" {
			opts.BaseURL = t.Profile.APIURL
		}
		source, err := client.NewAPIKeySource(t.Credential.APIKey, opts)
		if err != nil {
			return nil, failure.Wrap(err, EnvCredential+" cannot be used", "")
		}
		return source, nil
	case EnvToken:
		return envToken{cred: t.Credential}, nil
	default:
		return c.profiles().Tokens(t.Name, t.Profile, t.Credential, profile.Renewal{
			Exchange: c.exchange,
			Now:      c.app.Now,
			Warn: func(err error) {
				_, _ = fmt.Fprintln(c.app.Stderr, "warning: could not store the renewed token:", err)
			},
		}), nil
	}
}

// envToken is the token of CS_TOKEN, which nothing renews: cred is the
// credential the target read from the variable.
type envToken struct{ cred profile.Credential }

func (t envToken) Token(context.Context) (string, error) { return t.cred.Token, nil }

// AccessToken returns the token with the expiry the token itself names, if
// any: nothing else knows when a token given as it is expires.
func (t envToken) AccessToken(context.Context) (client.AccessToken, error) {
	return t.cred.AccessToken(), nil
}

// Refresh fails: a token of the environment is the one there is.
func (t envToken) Refresh(context.Context, string) (string, error) {
	return "", failure.Usage("Sous refused the token of "+EnvToken, "set "+EnvToken+" to a token Sous accepts, or an API key in "+EnvCredential)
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
// with the API key source of the SDK, and says when the token expires as the
// source does: the expires_in of the exchange, on the clock of cs, which the
// stored expiry is compared with.
func (c *cli) exchange(ctx context.Context, tokenURL, apiKey string) (string, time.Time, error) {
	if host, plain := withoutTLS(tokenURL); plain {
		_, _ = fmt.Fprintf(c.app.Stderr, "warning: the API key goes to %s without TLS\n", host)
	}
	source, err := client.NewAPIKeySource(apiKey, client.APIKeyOptions{
		TokenURL:   tokenURL,
		HTTPClient: c.app.HTTPClient,
		UserAgent:  "cs/" + c.app.Version.Version,
		Now:        c.app.Now,
	})
	if err != nil {
		return "", time.Time{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, authTimeout)
	defer cancel()
	token, err := source.AccessToken(ctx)
	if err != nil {
		return "", time.Time{}, explainExchange(tokenURL, err)
	}
	return token.Token, token.ExpiresAt, nil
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
