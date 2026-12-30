package codeq

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

// TenantCredentialPath is where a tenant keeps the Tikti API key that lets
// Sous use the tenant's queues. Secret providers scope the path to the tenant.
const TenantCredentialPath = "codeq/credential" //nolint:gosec // G101: the path of a secret, not a credential

// owner says whose queues a call reaches. The zero value is a tenant without
// a name, which has no credential, so a missing tenant can never fall back to
// the installation's queues.
type owner struct {
	platform bool
	tenant   string
}

var platform = owner{platform: true}

func tenantOwner(tenant string) owner { return owner{tenant: strings.TrimSpace(tenant)} }

func (o owner) String() string {
	if o.platform {
		return "this installation"
	}
	return "tenant " + o.tenant
}

// tokenSource holds the API key of every owner. codeQ takes the tenant of a
// request only from its token, so the token used decides which queues a call
// can reach.
type tokenSource struct {
	tokenURL string
	platform string
	secrets  secrets.Provider
	client   *http.Client
	now      func() time.Time

	mu   sync.Mutex
	keys map[owner]*tikti.APIKey
}

// clientTokens is how a client of codeQ asks for its token: again, with the
// token that codeQ refused, when it did.
type clientTokens = func(ctx context.Context, refused string) (string, error)

// of returns the tokens with which the owner's queues are reached: its
// tasks are created and worked on with them and, for the installation, its
// schedules are kept. A refused token is replaced: Tikti may have rotated
// its signing key or revoked the credential since it was cached.
func (s *tokenSource) of(o owner) clientTokens {
	return func(ctx context.Context, refused string) (string, error) {
		key := s.key(o)
		if refused != "" && !key.Replace(refused) {
			return "", cserrors.New(cserrors.CSCodeQNotConnected,
				fmt.Sprintf("codeQ refuses the token that Tikti has just issued for the codeQ credential of %s", o))
		}
		token, err := key.Token(ctx)
		var refusedKey *tikti.RefusedError
		if errors.As(err, &refusedKey) {
			return "", cserrors.New(cserrors.CSCodeQNotConnected,
				fmt.Sprintf("Tikti refused the codeQ credential of %s: %s", o, refusedKey.Reason))
		}
		return token, err
	}
}

func (s *tokenSource) key(o owner) *tikti.APIKey {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key, ok := s.keys[o]; ok {
		return key
	}
	key := &tikti.APIKey{
		TokenURL:   s.tokenURL,
		Client:     s.client,
		Now:        func() time.Time { return s.now() },
		Credential: func(ctx context.Context) (string, error) { return s.credential(ctx, o) },
	}
	// A tenant can store any credential in its own secret. Using one of
	// another tenant would route its messages to that tenant's queues.
	if !o.platform {
		key.Accept = func(token string) error {
			issuedFor, err := tikti.TokenTenant(token)
			if err != nil {
				return err
			}
			if issuedFor != o.tenant {
				return cserrors.New(cserrors.CSCodeQNotConnected, "the codeQ credential of tenant "+o.tenant+" belongs to another tenant")
			}
			return nil
		}
	}
	s.keys[o] = key
	return key
}

func (s *tokenSource) credential(ctx context.Context, o owner) (string, error) {
	if o.platform {
		return s.platform, nil
	}
	if o.tenant == "" {
		return "", cserrors.New(cserrors.CSCodeQNotConnected, "a tenant is required to use a codeQ queue")
	}
	value, err := s.secrets.Get(ctx, o.tenant, secrets.SecretRef{Name: "codeq_credential", Path: TenantCredentialPath})
	if err != nil {
		var cserr *cserrors.CSError
		if errors.As(err, &cserr) && cserr.Code == cserrors.CSSecretNotFound {
			return "", cserrors.New(cserrors.CSCodeQNotConnected,
				fmt.Sprintf("tenant %s has no codeQ credential: store a Tikti API key for its codeQ audience in the secret %q", o.tenant, TenantCredentialPath))
		}
		return "", cserrors.Wrap(cserrors.CSSecretUnavailable, "read codeQ credential of tenant "+o.tenant, err)
	}
	if value = strings.TrimSpace(value); value == "" {
		return "", cserrors.New(cserrors.CSCodeQNotConnected, "the codeQ credential of tenant "+o.tenant+" is empty")
	}
	return value, nil
}
