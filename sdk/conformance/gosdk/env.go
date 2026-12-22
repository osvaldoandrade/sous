package gosdk

import (
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/client"
)

// The variables of the environment of a runner, which README.md lists.
const (
	EnvBaseURL    = "SOUS_CONFORMANCE_BASE_URL"
	EnvGatewayURL = "SOUS_CONFORMANCE_GATEWAY_URL"
	EnvRun        = "SOUS_CONFORMANCE_RUN"
	EnvSuite      = "SOUS_CONFORMANCE_SUITE"
	EnvFixtures   = "SOUS_CONFORMANCE_FIXTURES"
)

// principals are the principals of the suite: the variables of their tenant
// and of their API key.
var principals = []struct{ name, tenant, credential string }{
	{"default", "SOUS_STACK_TENANT", "SOUS_STACK_LOGIN_CREDENTIAL"},
	{"reader", "SOUS_STACK_TENANT", "SOUS_STACK_READER_CREDENTIAL"},
	{"throttled", "SOUS_STACK_THROTTLED_TENANT", "SOUS_STACK_THROTTLED_CREDENTIAL"},
	{"admin", "SOUS_STACK_ADMIN_TENANT", "SOUS_STACK_ADMIN_CREDENTIAL"},
}

// envValues are the variables behind each ${env.<key>}.
var envValues = map[string]string{
	"tenant":           "SOUS_STACK_TENANT",
	"other_tenant":     "SOUS_STACK_OTHER_TENANT",
	"throttled_tenant": "SOUS_STACK_THROTTLED_TENANT",
	"admin_tenant":     "SOUS_STACK_ADMIN_TENANT",
}

// FromEnv builds, from the environment that getenv reads, the client of each
// principal, with the token source of its API key, and the values of
// ${env.<key>}. It fails, naming every variable that is missing.
func FromEnv(getenv func(string) string) (map[string]*client.Client, map[string]string, error) {
	var missing []string
	need := func(name string) string {
		v := strings.TrimSpace(getenv(name))
		if v == "" {
			missing = append(missing, name)
		}
		return v
	}
	base, gateway := need(EnvBaseURL), need(EnvGatewayURL)
	env := map[string]string{}
	for key, name := range envValues {
		env[key] = need(name)
	}
	keys := map[string][2]string{}
	for _, p := range principals {
		keys[p.name] = [2]string{need(p.tenant), need(p.credential)}
	}
	if len(missing) > 0 {
		return nil, nil, fmt.Errorf("%s not set: start the stack with make stack-up and run make test-conformance", strings.Join(missing, ", "))
	}
	clients := map[string]*client.Client{}
	for _, p := range principals {
		source, err := client.NewAPIKeySource(keys[p.name][1], client.APIKeyOptions{BaseURL: base, UserAgent: "sous-conformance"})
		if err != nil {
			return nil, nil, fmt.Errorf("the API key of %s: %w", p.name, err)
		}
		c, err := client.New(client.Options{
			BaseURL: base, GatewayURL: gateway, Tenant: keys[p.name][0], TokenSource: source, UserAgent: "sous-conformance",
		})
		if err != nil {
			return nil, nil, fmt.Errorf("the client of %s: %w", p.name, err)
		}
		clients[p.name] = c
	}
	return clients, env, nil
}
