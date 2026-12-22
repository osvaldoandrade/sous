package cli

import (
	"fmt"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// defaultNamespace is the namespace of a command that no flag, variable or
// profile gives one.
const defaultNamespace = "default"

// target is where a command sends its requests and as whom: a profile with
// what the flags and the environment change of it.
type target struct {
	// Name is the name of the profile.
	Name string
	// Profile is the profile with the overrides applied.
	Profile    profile.Profile
	Credential profile.Credential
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

// profileName is the profile of the run: --profile, $CS_PROFILE or default.
func (c *cli) profileName() string {
	for _, name := range []string{c.profileFlag, c.env(EnvProfile)} {
		if name != "" {
			return name
		}
	}
	return profile.DefaultName
}

// profiles returns the store of the profiles, turning the session of the cs
// without profiles into one the first time.
func (c *cli) profiles() *profile.Store {
	if c.store != nil {
		return c.store
	}
	c.store = profile.NewStore(c.app.ConfigDir)
	switch m, err := c.store.Migrate(); {
	case err != nil:
		_, _ = fmt.Fprintf(c.app.Stderr, "warning: the session of an earlier cs was not moved to a profile: %v\n", err)
	case m.From != "":
		_, _ = fmt.Fprintf(c.app.Stderr, "cs: moved the session in %s to the profile %q in %s\n", m.From, m.Profile, c.store.Dir())
	}
	return c.store
}

// target resolves where the command goes. Each field comes from the first
// of: a flag, the environment, the profile, the default.
func (c *cli) target() (target, error) {
	t := target{Name: c.profileName()}
	p, cred, ok, err := c.profiles().Get(t.Name)
	if err != nil {
		return t, failure.Wrap(err, "could not read the profiles of cs", "fix or remove the file, then log in again with cs auth login")
	}
	t.Profile, t.Credential, t.Saved = p, cred, ok
	override := func(field *string, values ...string) {
		for _, v := range values {
			if v != "" {
				*field = v
				return
			}
		}
	}
	override(&t.Profile.APIURL, c.env(EnvAPIURL))
	override(&t.Profile.GatewayURL, c.env(EnvGatewayURL))
	override(&t.Profile.Tenant, c.env(EnvTenant))
	override(&t.Profile.Namespace, c.namespace, c.env(EnvNamespace))
	if t.Profile.Namespace == "" {
		t.Profile.Namespace = defaultNamespace
	}
	return t, nil
}

// loggedIn returns the target of a command that needs a session.
func (c *cli) loggedIn() (target, error) {
	t, err := c.target()
	if err != nil {
		return t, err
	}
	switch {
	case t.Profile.APIURL == "" || t.Profile.Tenant == "":
		return t, failure.Usage(notLoggedIn(t.Name), "log in with cs auth login")
	case t.Credential.Empty():
		return t, failure.Usage(notLoggedIn(t.Name), "log in with cs auth login")
	}
	return t, nil
}

func notLoggedIn(name string) string {
	if name == profile.DefaultName {
		return "not logged in"
	}
	return "not logged in with profile " + name
}
