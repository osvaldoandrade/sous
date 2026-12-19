package invoke

import (
	"context"
	"sync"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/registry"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

// Installation is how the processes of one installation recognize each
// other. Every one of them is given the installation's API key for codeQ, a
// key of the tenant that is reserved for the installation. A process shows
// that it is one of them with a token of that key; another accepts it when
// the token is of the same Tikti, the same tenant and the same audience as
// its own.
//
// It grants nothing new. Whoever holds such a token can already put
// invocations for any tenant on the installation's queue.
type Installation struct {
	cfg config.Config
	key *tikti.APIKey

	mu       sync.Mutex
	tenant   string
	verifier authz.Provider
}

// NewInstallation reads the installation's credential from the configuration
// of codeQ. It does not contact Tikti.
func NewInstallation(cfg config.Config) (*Installation, error) {
	settings := cfg.Plugins.Messaging.CodeQ
	credential, err := tikti.ReadCredential("plugins.messaging.codeq", settings.Credential, settings.CredentialFile)
	if err != nil {
		return nil, err
	}
	return &Installation{cfg: cfg, key: tikti.NewAPIKey(settings.TokenURL, credential)}, nil
}

// Token returns the token this process shows to the others.
func (i *Installation) Token(ctx context.Context) (string, error) { return i.key.Token(ctx) }

// Verify accepts the bearer token of another process of this installation.
func (i *Installation) Verify(ctx context.Context, bearer string) error {
	tenant, verifier, err := i.identity(ctx)
	if err != nil {
		return err
	}
	principal, err := verifier.Introspect(ctx, bearer)
	if err != nil {
		return err
	}
	if principal.Tenant != tenant {
		return cserrors.New(cserrors.CSAuthzDenied, "the token is not of this installation")
	}
	return nil
}

// identity learns, from this process's own token, which tenant and audience
// the installation's tokens carry.
func (i *Installation) identity(ctx context.Context) (string, authz.Provider, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.verifier != nil {
		return i.tenant, i.verifier, nil
	}
	own, err := i.key.Token(ctx)
	if err != nil {
		return "", nil, err
	}
	tenant, audience, err := tikti.TokenIdentity(own)
	if err != nil {
		return "", nil, err
	}
	if tenant == "" || audience == "" {
		return "", nil, cserrors.New(cserrors.CSIdentityUnavailable, "the installation's token names no tenant or no audience")
	}
	cfg := i.cfg
	cfg.Plugins.AuthN.Tikti.Audience = audience
	verifier, err := registry.NewAuthN(cfg)
	if err != nil {
		return "", nil, err
	}
	i.tenant, i.verifier = tenant, verifier
	return tenant, verifier, nil
}
