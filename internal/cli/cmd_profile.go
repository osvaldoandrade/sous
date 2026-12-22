package cli

import (
	"errors"
	"time"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/output"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// profileEntry is a profile as cs profile list and show print it: where it
// sends its requests and what kind of credential it has, never the
// credential itself.
type profileEntry struct {
	Name string `json:"name"`
	// Current says that a command without --profile and CS_PROFILE uses it.
	Current    bool   `json:"current"`
	APIURL     string `json:"api_url"`
	GatewayURL string `json:"gateway_url,omitempty"`
	Tenant     string `json:"tenant"`
	Namespace  string `json:"namespace"`
	TokenURL   string `json:"token_url,omitempty"`
	// Credential is api key, access token or none.
	Credential string `json:"credential"`
	// CredentialStore is where the profile keeps it: file or keychain.
	CredentialStore string `json:"credential_store"`
	TokenExpiresAt  int64  `json:"token_expires_at,omitempty"`
	ConfigFile      string `json:"config_file,omitempty"`
	// CredentialFile is credentials.json, and Keychain the item of the
	// keychain, of the store of the profile.
	CredentialFile string `json:"credentials_file,omitempty"`
	Keychain       string `json:"keychain,omitempty"`
}

func entryOf(name, current string, p profile.Profile, c profile.Credential) profileEntry {
	e := profileEntry{
		Name: name, Current: name == current, APIURL: p.APIURL, GatewayURL: p.GatewayURL,
		Tenant: p.Tenant, Namespace: first(p.Namespace, defaultNamespace), TokenURL: p.TokenURL,
		Credential: "none", CredentialStore: string(p.KeptIn()), TokenExpiresAt: c.TokenExpiresAt,
	}
	switch {
	case c.APIKey != "":
		e.Credential = "api key"
	case c.Token != "":
		e.Credential = "access token"
	}
	return e
}

func profileView() output.View[profileEntry] {
	return output.View[profileEntry]{Columns: []column[profileEntry]{
		{Name: "name", Value: func(e profileEntry) string {
			if e.Current {
				return e.Name + " *"
			}
			return e.Name
		}},
		{Name: "api_url", Value: func(e profileEntry) string { return e.APIURL }},
		{Name: "tenant", Value: func(e profileEntry) string { return e.Tenant }},
		{Name: "namespace", Value: func(e profileEntry) string { return e.Namespace }},
		{Name: "credential", Value: func(e profileEntry) string { return e.Credential }},
		{Name: "credential_store", Value: func(e profileEntry) string { return e.CredentialStore }},
	}}
}

func profileDetailView() output.View[profileEntry] {
	view := profileView()
	view.Columns = append(view.Columns,
		column[profileEntry]{Name: "gateway_url", Value: func(e profileEntry) string { return e.GatewayURL }},
		column[profileEntry]{Name: "token_url", Value: func(e profileEntry) string { return e.TokenURL }},
		column[profileEntry]{Name: "token_expires", Value: func(e profileEntry) string {
			if e.TokenExpiresAt == 0 {
				return ""
			}
			return time.Unix(e.TokenExpiresAt, 0).UTC().Format(time.RFC3339)
		}},
		column[profileEntry]{Name: "config_file", Value: func(e profileEntry) string { return e.ConfigFile }},
		column[profileEntry]{Name: "credentials_file", Value: func(e profileEntry) string { return e.CredentialFile }},
		column[profileEntry]{Name: "keychain", Value: func(e profileEntry) string { return e.Keychain }},
	)
	return view
}

func (c *cli) profileCommand() *cobra.Command {
	list := &cobra.Command{
		Use:   "list",
		Short: "List the profiles; the one a command uses without --profile is marked *",
		Args:  positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			store := c.profiles()
			cfg, creds, names, err := store.Load(cmd.Context())
			if err != nil {
				return failure.Wrap(err, "could not read the profiles of cs", "")
			}
			current := c.profileName()
			entries := make([]profileEntry, 0, len(names))
			for _, name := range names {
				entries = append(entries, entryOf(name, current, cfg.Profiles[name], creds.Profiles[name]))
			}
			return output.Many(c.printer, entries, profileView())
		},
	}
	show := &cobra.Command{
		Use:   "show [<name>]",
		Short: "Show a profile, the one in use by default, without its credential",
		Args:  positional("[<name>]"),
		RunE: func(cmd *cobra.Command, args []string) error {
			current := c.profileName()
			name := current
			if len(args) > 0 {
				name = args[0]
			}
			store := c.profiles()
			p, cred, ok, err := store.Get(cmd.Context(), name)
			if err != nil {
				return failure.Wrap(err, "could not read the profiles of cs", "")
			}
			if !ok {
				return noProfile(name)
			}
			e := entryOf(name, current, p, cred)
			e.ConfigFile = store.ConfigPath()
			e.CredentialFile, e.Keychain = locations(store, name, p)
			return output.One(c.printer, e, profileDetailView())
		},
	}
	use := &cobra.Command{
		Use:   "use <name>",
		Short: "Use a profile for the commands that name none with --profile or " + EnvProfile,
		Args:  positional("<name>"),
		RunE: func(_ *cobra.Command, args []string) error {
			if err := c.profiles().Use(args[0]); err != nil {
				return profileError(args[0], err)
			}
			return output.One(c.printer, profileChange{Profile: args[0], Change: "in use"}, profileChangeView())
		},
	}
	del := &cobra.Command{
		Use:   "delete <name>",
		Short: "Delete a profile and its credential, from the file or the keychain",
		Args:  positional("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := c.profiles().Delete(cmd.Context(), args[0]); err != nil {
				return profileError(args[0], err)
			}
			return output.One(c.printer, profileChange{Profile: args[0], Change: "deleted"}, profileChangeView())
		},
	}
	return newGroup("profile", "List, show, choose and delete the profiles of cs", list, show, use, del)
}

// profileChange is what cs profile use and delete print.
type profileChange struct {
	Profile string `json:"profile"`
	Change  string `json:"change"`
}

func profileChangeView() output.View[profileChange] {
	return output.View[profileChange]{Columns: []column[profileChange]{
		{Name: "profile", Value: func(p profileChange) string { return p.Profile }},
		{Name: "change", Value: func(p profileChange) string { return p.Change }},
	}}
}

// locations returns where the profile name, p, keeps its credential: the
// path of credentials.json, or else its item of the keychain.
func locations(store *profile.Store, name string, p profile.Profile) (file, keychain string) {
	if p.KeptIn() == profile.KeychainStore {
		return "", store.Location(name, p)
	}
	return store.Location(name, p), ""
}

func noProfile(name string) error {
	return failure.Usage("no profile "+quote(name), "cs profile list shows the profiles, and cs auth login --profile "+name+" makes one")
}

func profileError(name string, err error) error {
	if errors.Is(err, profile.ErrNoProfile) {
		return noProfile(name)
	}
	return failure.Wrap(err, "could not change the profiles of cs", "")
}
