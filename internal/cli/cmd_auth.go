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
	credentialStore              string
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
			"With --credential-store keychain, the key and the token go to the keychain of the\n" +
			"system instead: the macOS keychain, through /usr/bin/security, or the Secret\n" +
			"Service of Linux, through secret-tool. When that keychain cannot keep them, the\n" +
			"login fails and stores nothing. The profile keeps its store for the next logins;\n" +
			"a login that moves it removes the credential from the store it leaves.\n\n" +
			"With --token, or $" + EnvToken + ", cs logs in with an access token issued elsewhere,\n" +
			"which ends when the token expires.",
		Example: "  cs auth login --api-url http://localhost:8080 --credential-file key.txt\n" +
			"  cs auth login --profile prod --api-url https://sous.example.com --credential-store keychain",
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
	f.StringVar(&o.credentialStore, "credential-store", "", "Where to keep the credential: file for credentials.json, keychain for the keychain of the system (default: the profile's, or file)")
	cmd.MarkFlagsMutuallyExclusive("token", "credential-file")
	_ = cmd.RegisterFlagCompletionFunc("credential-store", func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
		return []string{string(profile.FileStore), string(profile.KeychainStore)}, cobra.ShellCompDirectiveNoFileComp
	})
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
			store := ""
			if s.target.CredentialFrom == "" {
				store = string(s.target.Profile.KeptIn())
			}
			return output.One(c.printer, identity{
				Profile: name, Subject: who.Sub, Tenant: who.Tenant, APIURL: s.target.Profile.APIURL,
				Namespace: s.target.Profile.Namespace, Login: describeLogin(s.target), CredentialStore: store, Roles: who.Roles,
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
	switch {
	case t.CredentialFrom != "":
		login += ", from " + t.CredentialFrom + ", not stored"
	case t.CredentialLocation != "":
		login += ", kept in " + t.CredentialLocation
	}
	return login
}

// identity is what cs auth whoami prints.
type identity struct {
	Profile   string `json:"profile"`
	Subject   string `json:"subject"`
	Tenant    string `json:"tenant"`
	APIURL    string `json:"api_url"`
	Namespace string `json:"namespace"`
	Login     string `json:"login"`
	// CredentialStore is the store of the credential of the profile, file
	// or keychain; empty for a credential of the environment.
	CredentialStore string   `json:"credential_store,omitempty"`
	Roles           []string `json:"roles"`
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
	// ExpiresAt is when the token expires, in Unix seconds, or 0 when
	// nothing says.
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
			// What gives the token says when it expires: the profile that
			// stores it, the exchange of an API key, or the token itself
			// when it was given as it is.
			token, err := s.tokens.AccessToken(cmd.Context())
			if err != nil {
				return err
			}
			printed := accessToken{Token: token.Token}
			if !token.ExpiresAt.IsZero() {
				printed.ExpiresAt = token.ExpiresAt.Unix()
			}
			return output.One(c.printer, printed, output.View[accessToken]{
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
	Removed         bool   `json:"removed"`
	CredentialStore string `json:"credential_store"`
	// File is credentials.json, and Keychain the item of the keychain, of
	// the store of the profile.
	File     string `json:"credentials_file,omitempty"`
	Keychain string `json:"keychain,omitempty"`
}

func (c *cli) authLogoutCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "logout",
		Short: "Remove the credential of the profile; its URLs stay for the next login",
		Long: "Remove the credential of the profile, from credentials.json or from the keychain of\n" +
			"the system, where the profile keeps it. Its URLs and its store stay for the next login.",
		Args: positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			store := c.profiles()
			name := c.profileName()
			p, _, err := store.Profile(name)
			if err != nil {
				return failure.Wrap(err, "could not read the profiles of cs", "")
			}
			removed, err := store.Logout(cmd.Context(), name)
			if err != nil {
				return failure.Wrap(err, "could not remove the credential of profile "+name+" from "+store.Location(name, p), "")
			}
			out := loggedOut{Profile: name, Removed: removed, CredentialStore: string(p.KeptIn())}
			out.File, out.Keychain = locations(store, name, p)
			view := output.View[loggedOut]{Columns: []column[loggedOut]{
				{Name: "profile", Value: func(l loggedOut) string { return l.Profile }},
				{Name: "removed", Value: func(l loggedOut) string {
					if l.Removed {
						return "the credential, from " + first(l.Keychain, l.File)
					}
					return "nothing: the profile was not logged in"
				}},
			}}
			return output.One(c.printer, out, view)
		},
	}
}
