package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// defaultNamespace is the namespace of a command that no flag, variable or
// profile gives one.
const defaultNamespace = "default"

// loginHint is the next step of a command that needs a login and has none.
const loginHint = "log in with cs auth login, or set " + EnvAPIURL + " with " + EnvCredential + " or " + EnvToken

// target is where a command sends its requests and as whom: a profile with
// what the flags and the environment change of it.
type target struct {
	// Name is the name of the profile.
	Name string
	// Profile is the profile with the overrides applied.
	Profile profile.Profile
	// Credential is that of a variable, or the profile's once loggedIn has
	// read it.
	Credential profile.Credential
	// CredentialFrom is the variable the credential comes from,
	// EnvCredential or EnvToken, or empty for the credential of the
	// profile. A credential of a variable is never stored.
	CredentialFrom string
	// CredentialLocation names where the profile keeps the credential that
	// loggedIn read: the path of credentials.json, or its item of the keychain.
	CredentialLocation string
	// Saved says that the profile is in config.json.
	Saved bool
}

// env reads a variable of the environment, "" when it is not set.
func (c *cli) env(key string) string {
	if c.app.LookupEnv == nil {
		return ""
	}
	v, _ := c.app.LookupEnv(key)
	return v
}

// profileName is the profile of the run: --profile, $CS_PROFILE, the one of
// cs profile use, or default.
func (c *cli) profileName() string {
	for _, name := range []string{c.profileFlag, c.env(EnvProfile)} {
		if name != "" {
			return name
		}
	}
	// A configuration that cannot be read is reported by what reads it next.
	current, _ := c.profiles().Current()
	return current
}

// profiles returns the store of the profiles, turning the session of the cs
// without profiles into one the first time.
func (c *cli) profiles() *profile.Store {
	if c.store != nil {
		return c.store
	}
	c.store = profile.NewStore(c.app.ConfigDir, profile.WithKeychain(c.app.Keychain))
	switch m, err := c.store.Migrate(); {
	case err != nil:
		_, _ = fmt.Fprintf(c.app.Stderr, "warning: the session of an earlier cs was not moved to a profile: %v\n", err)
	case m.From != "":
		_, _ = fmt.Fprintf(c.app.Stderr, "cs: moved the session in %s to the profile %q in %s\n", m.From, m.Profile, c.store.Dir())
	}
	return c.store
}

// target resolves where the command goes. Each field comes from the first
// of: a flag, the environment, the profile, the default. The credential
// comes from CS_CREDENTIAL, then CS_TOKEN; that of the profile is read by
// loggedIn, which needs it. A process without a configuration directory has
// no profiles, and runs on the environment alone.
func (c *cli) target() (target, error) {
	t := target{Name: c.profileName()}
	p, ok, err := c.profiles().Profile(t.Name)
	if err != nil && !errors.Is(err, profile.ErrNoConfigDir) {
		return t, failure.Wrap(err, "could not read the profiles of cs", "fix or remove the file, then log in again with cs auth login")
	}
	t.Profile, t.Saved = p, ok
	override := func(field *string, values ...string) {
		for _, v := range values {
			if v != "" {
				*field = v
				return
			}
		}
	}
	override(&t.Profile.APIURL, strings.TrimRight(c.env(EnvAPIURL), "/"))
	override(&t.Profile.GatewayURL, strings.TrimRight(c.env(EnvGatewayURL), "/"))
	override(&t.Profile.Tenant, c.env(EnvTenant))
	override(&t.Profile.Namespace, c.namespace, c.env(EnvNamespace))
	if t.Profile.Namespace == "" {
		t.Profile.Namespace = defaultNamespace
	}
	if key := strings.TrimSpace(c.env(EnvCredential)); key != "" {
		t.Credential, t.CredentialFrom = profile.Credential{APIKey: key}, EnvCredential
	} else if token := strings.TrimSpace(c.env(EnvToken)); token != "" {
		// A token given as it is comes from no exchange that says when it
		// expires: only its exp claim does, when it is a JWT with one.
		t.Credential, t.CredentialFrom = profile.Credential{Token: token, TokenExpiresAt: profile.TokenExpiry(token)}, EnvToken
	}
	return t, nil
}

// loggedIn returns the target of a command that needs a login: a control
// plane and a credential, of the environment or else of the profile, from
// the store the profile keeps it in. The tenant may be left to the token.
func (c *cli) loggedIn(ctx context.Context) (target, error) {
	t, err := c.target()
	if err != nil {
		return t, err
	}
	if t.CredentialFrom == "" && t.Saved {
		t.CredentialLocation = c.profiles().Location(t.Name, t.Profile)
		if t.Credential, err = c.profiles().Credential(ctx, t.Name, t.Profile); err != nil {
			hint := "fix or remove the file, then log in again with cs auth login"
			if t.Profile.KeptIn() == profile.KeychainStore {
				hint = "unlock the keychain, or log in again with cs auth login --credential-store file"
			}
			return t, failure.Wrap(err, "could not read the credential of profile "+t.Name+" from "+t.CredentialLocation, hint)
		}
	}
	if t.Profile.APIURL == "" || t.Credential.Empty() {
		return t, failure.Usage(notLoggedIn(t.Name), loginHint)
	}
	return t, nil
}

func notLoggedIn(name string) string {
	if name == profile.DefaultName {
		return "not logged in"
	}
	return "not logged in with profile " + name
}
