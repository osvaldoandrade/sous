package cli

import (
	"context"
	"io"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/output"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

func (c *cli) authCommand() *cobra.Command {
	return newGroup("auth", "Log in, and show who the session is",
		c.authLoginCommand(), c.authWhoamiCommand(), c.authTokenCommand(), c.authLogoutCommand())
}

// loginOptions are the flags of cs auth login.
type loginOptions struct {
	apiURL, gatewayURL, tiktiURL string
	credentialFile, token        string
	tenant                       string
}

func (c *cli) authLoginCommand() *cobra.Command {
	var o loginOptions
	cmd := &cobra.Command{
		Use:   "login",
		Short: "Log in with a Tikti API key of the tenant, and keep the session alive",
		Long: "Log in with a Tikti API key of the tenant, and keep the session alive.\n\n" +
			"The key is read from --credential-file, from $" + EnvCredential + ", or from standard input,\n" +
			"where a terminal is asked for it without echo. cs exchanges it for an access token\n" +
			"at the Tikti the control plane names, asks the control plane whether it accepts\n" +
			"the token, and only then stores the profile: its URLs, tenant and namespace in\n" +
			"config.json, the key and the token in credentials.json, readable by the user\n" +
			"alone. The token is renewed with the key before it expires.\n\n" +
			"With --token, or $" + EnvToken + ", cs logs in with an access token issued elsewhere,\n" +
			"which ends when the token expires.",
		Example: "  cs auth login --api-url http://localhost:8080 --credential-file key.txt\n" +
			"  cs auth login --profile prod --api-url https://sous.example.com",
		Args: positional(),
		RunE: func(cmd *cobra.Command, _ []string) error { return c.login(cmd, o) },
	}
	f := cmd.Flags()
	f.StringVar(&o.apiURL, "api-url", "", "Control plane URL (default: the profile's, or http://localhost:8080)")
	f.StringVar(&o.gatewayURL, "gateway-url", "", "HTTP gateway URL (default: the control plane's)")
	f.StringVar(&o.tiktiURL, "tikti-url", "", "Tikti URL (default: the one the control plane names)")
	f.StringVar(&o.credentialFile, "credential-file", "", "File with the Tikti API key (default: $"+EnvCredential+", or standard input)")
	f.StringVar(&o.token, "token", "", "Log in with an access token issued elsewhere, instead of an API key")
	f.StringVar(&o.tenant, "tenant", "", "Tenant the login must be for (default: the tenant of the key)")
	cmd.MarkFlagsMutuallyExclusive("token", "credential-file")
	return calls(cmd, "getLoginInfo", "getWhoami")
}

func (c *cli) authWhoamiCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "whoami",
		Short: "Show who the session is, for which tenant and with which roles",
		Args:  positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), authTimeout)
			defer cancel()
			who, err := s.Auth.Whoami(ctx)
			if err != nil {
				return err
			}
			name := s.target.Name
			if !s.target.Saved {
				name = ""
			}
			return output.One(c.printer, identity{
				Profile: name, Subject: who.Sub, Tenant: who.Tenant, APIURL: s.target.Profile.APIURL,
				Namespace: s.target.Profile.Namespace, Login: describeLogin(s.target), Roles: who.Roles,
			}, identityView())
		},
	}
	return calls(cmd, "getWhoami")
}

// describeLogin says how the target proves who it is, and where its
// credential comes from.
func describeLogin(t target) string {
	cred := t.Credential
	login := "access token"
	switch {
	case cred.APIKey != "":
		login = "API key, the token is renewed when it expires"
	case cred.TokenExpiresAt > 0:
		login = "access token, expires at " + time.Unix(cred.TokenExpiresAt, 0).UTC().Format(time.RFC3339)
	}
	if t.CredentialFrom != "" {
		login += ", from " + t.CredentialFrom + ", not stored"
	}
	return login
}

// identity is what cs auth whoami prints.
type identity struct {
	Profile   string   `json:"profile"`
	Subject   string   `json:"subject"`
	Tenant    string   `json:"tenant"`
	APIURL    string   `json:"api_url"`
	Namespace string   `json:"namespace"`
	Login     string   `json:"login"`
	Roles     []string `json:"roles"`
}

func identityView() output.View[identity] {
	return output.View[identity]{Columns: []column[identity]{
		{Name: "profile", Value: func(i identity) string { return i.Profile }},
		{Name: "subject", Value: func(i identity) string { return i.Subject }},
		{Name: "tenant", Value: func(i identity) string { return i.Tenant }},
		{Name: "api_url", Value: func(i identity) string { return i.APIURL }},
		{Name: "namespace", Value: func(i identity) string { return i.Namespace }},
		{Name: "login", Value: func(i identity) string { return i.Login }},
		{Name: "roles", Value: func(i identity) string { return strings.Join(i.Roles, " ") }},
	}}
}

// accessToken is what cs auth token prints.
type accessToken struct {
	Token string `json:"token"`
	// ExpiresAt is when the token expires, in Unix seconds, or 0 when it
	// does not say.
	ExpiresAt int64 `json:"expires_at"`
}

func (c *cli) authTokenCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "token",
		Short:   "Print an access token that is still valid, for other tools",
		Example: `  curl -H "Authorization: Bearer $(cs auth token)" http://localhost:8080/v1/auth/whoami`,
		Args:    positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			token, err := s.tokens.Token(cmd.Context())
			if err != nil {
				return err
			}
			return output.One(c.printer, accessToken{Token: token, ExpiresAt: profile.TokenExpiry(token)}, output.View[accessToken]{
				Columns: []column[accessToken]{
					{Name: "token", Value: func(a accessToken) string { return a.Token }},
					{Name: "expires", Value: func(a accessToken) string { return output.Millis(a.ExpiresAt * 1000) }},
				},
				Text: func(w io.Writer, a accessToken) error {
					_, err := io.WriteString(w, a.Token+"\n")
					return err
				},
			})
		},
	}
}

// loggedOut is what cs auth logout prints.
type loggedOut struct {
	Profile string `json:"profile"`
	// Removed says that there was a credential to remove.
	Removed bool   `json:"removed"`
	File    string `json:"credentials_file"`
}

func (c *cli) authLogoutCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "logout",
		Short: "Remove the credential of the profile; its URLs stay for the next login",
		Args:  positional(),
		RunE: func(*cobra.Command, []string) error {
			store := c.profiles()
			name := c.profileName()
			removed, err := store.Logout(name)
			if err != nil {
				return failure.Wrap(err, "could not remove the credential of profile "+name, "")
			}
			view := output.View[loggedOut]{Columns: []column[loggedOut]{
				{Name: "profile", Value: func(l loggedOut) string { return l.Profile }},
				{Name: "removed", Value: func(l loggedOut) string {
					if l.Removed {
						return "the credential, from " + l.File
					}
					return "nothing: the profile was not logged in"
				}},
			}}
			return output.One(c.printer, loggedOut{Profile: name, Removed: removed, File: store.CredentialsPath()}, view)
		},
	}
}
