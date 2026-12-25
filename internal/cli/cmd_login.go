package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/output"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

const (
	// defaultAPIURL is the control plane of a login that names none.
	defaultAPIURL = "http://localhost:8080"
	// maxCredentialBytes bounds an API key read from standard input.
	maxCredentialBytes = 4 << 10
)

// loginResult is what cs auth login prints.
type loginResult struct {
	Profile        string `json:"profile"`
	APIURL         string `json:"api_url"`
	Subject        string `json:"subject"`
	Tenant         string `json:"tenant"`
	Namespace      string `json:"namespace"`
	Renews         bool   `json:"renews"`
	TokenExpiresAt int64  `json:"token_expires_at,omitempty"`
	ConfigFile     string `json:"config_file"`
	// CredentialStore is file or keychain: CredentialFile is credentials.json
	// of the one, Keychain the item of the other.
	CredentialStore string `json:"credential_store"`
	CredentialFile  string `json:"credentials_file,omitempty"`
	Keychain        string `json:"keychain,omitempty"`
}

// login gets an access token, asks the control plane whether it accepts the
// token, and only then stores the profile.
func (c *cli) login(cmd *cobra.Command, o loginOptions) error {
	kept, err := profile.ParseCredentialStore(o.credentialStore)
	if err != nil {
		return failure.Usagef("--credential-store must be file or keychain, got %q", o.credentialStore)
	}
	ctx, cancel := context.WithTimeout(cmd.Context(), authTimeout)
	defer cancel()
	name := c.profileName()
	store := c.profiles()
	saved, _, err := store.Profile(name)
	if err != nil {
		return failure.Wrap(err, "could not read the profiles of cs", "fix or remove the file")
	}
	// The profile keeps what the login was given, and what it had.
	p := saved
	if kept != "" {
		p.CredentialStore = kept
	}
	p.APIURL = first(trimURL(o.apiURL), trimURL(c.env(EnvAPIURL)), trimURL(saved.APIURL), defaultAPIURL)
	p.GatewayURL = first(trimURL(o.gatewayURL), trimURL(c.env(EnvGatewayURL)), trimURL(saved.GatewayURL))
	p.Namespace = first(c.namespace, saved.Namespace)
	if err := checkURL("--api-url", p.APIURL); err != nil {
		return err
	}
	if p.GatewayURL != "" {
		if err := checkURL("--gateway-url", p.GatewayURL); err != nil {
			return err
		}
	}
	// An API key in the environment wins over a token there: the key keeps
	// the session alive.
	token := o.token
	if token == "" && o.credentialFile == "" && c.env(EnvCredential) == "" {
		token = c.env(EnvToken)
	}
	anonymous, err := c.newClient(p, "", nil)
	if err != nil {
		return err
	}
	var cred profile.Credential
	if token = strings.TrimSpace(token); token != "" {
		// A token given as it is comes from no exchange that says when it
		// expires: its exp claim does, when it is a JWT with one, or else
		// the whoami below.
		cred.Token, cred.TokenExpiresAt = token, profile.TokenExpiry(token)
		p.TokenURL = ""
	} else {
		if p.TokenURL, err = c.tokenURL(ctx, anonymous, p.APIURL, o.tiktiURL); err != nil {
			return err
		}
		if cred.APIKey, err = c.readAPIKey(o.credentialFile, p.TokenURL); err != nil {
			return err
		}
		var expiresAt time.Time
		if cred.Token, expiresAt, err = c.exchange(ctx, p.TokenURL, cred.APIKey); err != nil {
			return err
		}
		cred.TokenExpiresAt = expiresAt.Unix()
	}

	withToken, err := c.newClient(p, "", client.StaticToken(cred.Token))
	if err != nil {
		return err
	}
	who, err := withToken.Auth.Whoami(ctx)
	if err != nil {
		return refusedToken(p.APIURL, err)
	}
	if who.Tenant == "" {
		return &failure.Error{Kind: failure.Unavailable, Message: "the control plane at " + p.APIURL + " did not name the tenant of the token"}
	}
	if o.tenant != "" && o.tenant != who.Tenant {
		return failure.Usage(fmt.Sprintf("the login is for tenant %q, not %q", who.Tenant, o.tenant),
			"use an API key or a token of the tenant you want, or drop --tenant")
	}
	p.Tenant = who.Tenant
	if cred.TokenExpiresAt == 0 {
		// A token given as it is that names no expiry expires when the
		// control plane, which read it, says.
		cred.TokenExpiresAt = who.ExpiresAt
	}
	// A keychain may ask the user to unlock it: the save is not bound by
	// the time of the requests.
	if err := c.save(cmd.Context(), name, p, cred); err != nil {
		return err
	}
	result := loginResult{
		Profile: name, APIURL: p.APIURL, Subject: who.Sub, Tenant: who.Tenant, Namespace: first(p.Namespace, defaultNamespace),
		Renews: cred.APIKey != "", TokenExpiresAt: cred.TokenExpiresAt,
		ConfigFile: store.ConfigPath(), CredentialStore: string(p.KeptIn()),
	}
	result.CredentialFile, result.Keychain = locations(store, name, p)
	return output.One(c.printer, result, loginView())
}

// save stores the profile of a login with its credential. A credential left
// in the store the profile moved from is a warning: the login succeeded. A
// keychain that cannot keep the credential fails the login, which stores
// nothing: cs never writes a secret to a file the user did not choose.
func (c *cli) save(ctx context.Context, name string, p profile.Profile, cred profile.Credential) error {
	store := c.profiles()
	err := store.Save(ctx, name, p, cred)
	var leftover *profile.LeftoverError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &leftover):
		_, _ = fmt.Fprintln(c.app.Stderr, "warning: "+leftover.Error())
		return nil
	case p.KeptIn() == profile.KeychainStore:
		return failure.Wrap(err, "could not keep the credential of profile "+name+" in "+store.Location(name, p),
			"log in with --credential-store file to keep it in "+store.CredentialsPath()+", which only you can read")
	}
	return failure.Wrap(err, "could not store profile "+name, "")
}

func loginView() output.View[loginResult] {
	return output.View[loginResult]{
		Columns: []column[loginResult]{
			{Name: "profile", Value: func(l loginResult) string { return l.Profile }},
			{Name: "api_url", Value: func(l loginResult) string { return l.APIURL }},
			{Name: "subject", Value: func(l loginResult) string { return l.Subject }},
			{Name: "tenant", Value: func(l loginResult) string { return l.Tenant }},
			{Name: "namespace", Value: func(l loginResult) string { return l.Namespace }},
		},
		Text: func(w io.Writer, l loginResult) error {
			var b strings.Builder
			fmt.Fprintf(&b, "logged in to %s as %s (tenant %s), profile %s\n", l.APIURL, l.Subject, l.Tenant, l.Profile)
			if !l.Renews && l.TokenExpiresAt > 0 {
				fmt.Fprintf(&b, "the token expires at %s; log in again after that\n", time.Unix(l.TokenExpiresAt, 0).UTC().Format(time.RFC3339))
			}
			fmt.Fprintf(&b, "saved the profile to %s and its credential to %s\n", l.ConfigFile, first(l.Keychain, l.CredentialFile))
			_, err := io.WriteString(w, b.String())
			return err
		},
	}
}

// tokenURL is where the API key is exchanged: at the Tikti the user named
// or, without one, at the Tikti the control plane trusts.
func (c *cli) tokenURL(ctx context.Context, anonymous *client.Client, apiURL, tiktiURL string) (string, error) {
	if tiktiURL = trimURL(tiktiURL); tiktiURL != "" {
		if err := checkURL("--tikti-url", tiktiURL); err != nil {
			return "", err
		}
		return tiktiURL + client.TokenPath, nil
	}
	info, err := anonymous.Auth.Provider(ctx)
	if err != nil {
		return "", err
	}
	if checkURL("token_url", info.TokenURL) != nil {
		return "", &failure.Error{Kind: failure.Unavailable, Message: "the control plane at " + apiURL + " did not say where to log in", Hint: "pass --tikti-url <url>"}
	}
	// Whoever can alter that answer chooses where the key is sent.
	if host, plain := withoutTLS(apiURL); plain {
		_, _ = fmt.Fprintf(c.app.Stderr, "warning: %s named the Tikti to log in to without TLS; --tikti-url names it yourself\n", host)
	}
	return info.TokenURL, nil
}

// readAPIKey returns the API key: from the file, from CS_CREDENTIAL, or from
// standard input, where a terminal is asked without echo.
func (c *cli) readAPIKey(file, tokenURL string) (string, error) {
	var raw []byte
	switch {
	case file != "":
		var err error
		if raw, err = readFile(file); err != nil {
			return "", failure.Wrap(err, "could not read the API key", "check --credential-file")
		}
	case c.env(EnvCredential) != "":
		raw = []byte(c.env(EnvCredential))
	default:
		typed, asked, err := c.app.ReadSecret("Tikti API key for " + origin(tokenURL) + ": ")
		if err != nil {
			return "", failure.Wrap(err, "could not read the API key", "pass --credential-file <file> or set "+EnvCredential)
		}
		if raw = typed; !asked {
			if raw, err = io.ReadAll(io.LimitReader(c.app.Stdin, maxCredentialBytes)); err != nil {
				return "", failure.Wrap(err, "could not read the API key from standard input", "pass --credential-file <file> or set "+EnvCredential)
			}
		}
	}
	key := strings.TrimSpace(string(raw))
	if key == "" {
		return "", failure.Usage("no API key given",
			"pass --credential-file <file>, set "+EnvCredential+" or pipe the key to standard input; a tenant administrator creates the key in Tikti")
	}
	return key, nil
}

// refusedToken is the failure of a whoami that did not accept the token of
// a login.
func refusedToken(apiURL string, err error) error {
	apiErr, ok := client.AsAPIError(err)
	if !ok || apiErr.Status != 401 && apiErr.Status != 403 {
		return err
	}
	return &failure.Error{
		Kind:      failure.Refused,
		Message:   fmt.Sprintf("Sous at %s refused the token: %s %s", apiURL, apiErr.Code, apiErr.Message),
		Hint:      "the API key or token must be of the Tikti and of the audience this Sous is configured with; run cs auth login with one that is",
		Status:    apiErr.Status,
		Code:      apiErr.Code,
		RequestID: apiErr.RequestID,
	}
}

// checkURL refuses what is not an http or https URL with a host.
func checkURL(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return failure.Usagef("%s must be an http or https URL, got %q", name, raw)
	}
	return nil
}

func trimURL(s string) string { return strings.TrimRight(strings.TrimSpace(s), "/") }

// first returns the first of values that is not empty.
func first(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
