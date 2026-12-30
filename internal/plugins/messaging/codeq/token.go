package codeq

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

// TenantCredentialPath is where a tenant keeps the Tikti API key that lets
// Sous create tasks on the tenant's queues. Secret providers scope the path
// to the tenant.
const TenantCredentialPath = "codeq/credential" //nolint:gosec // G101: the path of a secret, not a credential

// TenantWorkerPath is where a tenant keeps the account that lets Sous work
// on the tasks of the tenant's queues: the e-mail address and the password
// of an account of the tenant in Tikti, as "address:password".
const TenantWorkerPath = "codeq/worker" //nolint:gosec // G101: the path of a secret, not a credential

// workerAudience is the audience of the tokens codeQ accepts from workers.
const workerAudience = "codeq-worker"

// workerScopes are what a consumer does with a task: it claims it, keeps its
// lease, gives it back (which covers a defer) and answers it.
var workerScopes = []string{"codeq:claim", "codeq:heartbeat", "codeq:nack", "codeq:result"}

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

// workerSettings are what the exchange of a sign-in for the token of a
// consumer needs: where Tikti's accounts API is, the API key of the Tikti
// installation, which that API asks for, and the account of the
// installation, as "address:password". The two secrets are named by the
// configuration, directly or as files, and read when a consumer signs in: a
// process that consumes nothing needs neither.
type workerSettings struct {
	accountsURL          string
	apiKey, apiKeyFile   string
	account, accountFile string
}

// workerSettingsOf takes the settings of the exchange from the configuration.
func workerSettingsOf(cfg config.Config) workerSettings {
	worker, identity := cfg.Plugins.Messaging.CodeQ.Worker, cfg.Plugins.AuthN.Tikti
	return workerSettings{
		accountsURL: strings.TrimSpace(worker.AccountsURL),
		apiKey:      identity.APIKey, apiKeyFile: identity.APIKeyFile,
		account: worker.Account, accountFile: worker.AccountFile,
	}
}

// installationKey reads the API key of the Tikti installation.
func (w workerSettings) installationKey(context.Context) (string, error) {
	key, err := tikti.ReadSecret("plugins.authn.tikti.api_key", "the API key of the Tikti installation, which Tikti asks of a consumer that signs in", w.apiKey, w.apiKeyFile)
	if err != nil {
		return "", cserrors.Wrap(cserrors.CSCodeQNotConnected, "this process cannot work on codeQ's queues", err)
	}
	return key, nil
}

// installationAccount reads the account of the installation.
func (w workerSettings) installationAccount() (string, error) {
	account, err := tikti.ReadSecret("plugins.messaging.codeq.worker.account", "an account of the tenant reserved for this installation, as address:password", w.account, w.accountFile)
	if err != nil {
		return "", cserrors.Wrap(cserrors.CSCodeQNotConnected, "this process cannot work on the installation's queues", err)
	}
	return account, nil
}

// tokenSource holds the credentials of every owner and gets their tokens
// from Tikti. codeQ takes the tenant of a request only from its token, so
// the token used decides which queues a call can reach.
//
// An owner has two credentials, because Tikti has two ways to a token and
// codeQ asks different things of them. Creating a task and keeping a
// schedule take the token of an API key. Working on tasks takes a token that
// lists the commands it may claim, in the claim eventTypes, which Tikti
// writes only into the token it exchanges for the sign-in of an account.
type tokenSource struct {
	tokenURL string
	platform string
	worker   workerSettings
	secrets  secrets.Provider
	client   *http.Client
	now      func() time.Time

	mu       sync.Mutex
	keys     map[owner]*tikti.APIKey
	accounts map[owner]*tikti.Account
	// signedIn holds, for each owner whose consumers asked for a token, why
	// the last of them got none, or nil.
	signedIn map[owner]error
}

func newTokenSource(tokenURL, credential string, worker workerSettings, tenantSecrets secrets.Provider) *tokenSource {
	return &tokenSource{
		tokenURL: tokenURL,
		platform: credential,
		worker:   worker,
		secrets:  tenantSecrets,
		client:   tikti.NewHTTPClient(8),
		now:      time.Now,
		keys:     map[owner]*tikti.APIKey{},
		accounts: map[owner]*tikti.Account{},
		signedIn: map[owner]error{},
	}
}

// clientTokens is how a client of codeQ asks for its token: again, with the
// token that codeQ refused, when it did.
type clientTokens = func(ctx context.Context, refused string) (string, error)

// producer returns the tokens with which the owner's tasks are created and,
// for the installation, its schedules are kept.
func (s *tokenSource) producer(o owner) clientTokens {
	return func(ctx context.Context, refused string) (string, error) {
		key := s.key(o)
		if refused != "" && !key.Replace(refused) {
			return "", cserrors.New(cserrors.CSCodeQNotConnected,
				fmt.Sprintf("codeQ refuses the token that Tikti has just issued for the codeQ credential of %s", o))
		}
		return s.explained(o, "credential")(key.Token(ctx))
	}
}

// consumer returns the tokens with which the owner's tasks of the commands
// are worked on, and a function that says that the work is over. Until then
// every token of the owner lists the commands.
func (s *tokenSource) consumer(o owner, commands ...string) (tokens clientTokens, done func()) {
	account := s.account(o)
	done = account.Use(commands...)
	return func(ctx context.Context, refused string) (string, error) {
		if refused != "" && !account.Replace(refused) {
			return "", cserrors.New(cserrors.CSCodeQNotConnected,
				fmt.Sprintf("codeQ refuses the token that Tikti has just issued for the worker account of %s", o))
		}
		token, err := s.explained(o, "worker account")(account.Token(ctx, commands...))
		s.mu.Lock()
		s.signedIn[o] = err
		s.mu.Unlock()
		return token, err
	}, done
}

// consumers returns nil when the consumers of the owner have their token,
// and why not otherwise.
func (s *tokenSource) consumers(o owner) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err, asked := s.signedIn[o]
	if !asked {
		return errors.New("they have not asked for their token yet")
	}
	return err
}

// explained returns a function that passes a token on, and says of which
// credential of which owner Tikti refused one.
func (s *tokenSource) explained(o owner, credential string) func(string, error) (string, error) {
	return func(token string, err error) (string, error) {
		var refusedKey *tikti.RefusedError
		var refusedAccount *tikti.AccountRefusedError
		var otherTenant *tikti.OtherTenantError
		switch {
		case errors.As(err, &otherTenant):
			return "", cserrors.New(cserrors.CSCodeQNotConnected, fmt.Sprintf("the codeQ %s of %s belongs to another tenant", credential, o))
		case errors.As(err, &refusedKey):
			return "", cserrors.New(cserrors.CSCodeQNotConnected,
				fmt.Sprintf("Tikti refused the codeQ %s of %s: %s", credential, o, refusedKey.Reason))
		case errors.As(err, &refusedAccount):
			return "", cserrors.New(cserrors.CSCodeQNotConnected,
				fmt.Sprintf("Tikti refused the codeQ %s of %s: %s", credential, o, refusedAccount.Reason))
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
				return cserrors.New(cserrors.CSCodeQNotConnected, "the codeQ credential of "+o.String()+" belongs to another tenant")
			}
			return nil
		}
	}
	s.keys[o] = key
	return key
}

func (s *tokenSource) account(o owner) *tikti.Account {
	s.mu.Lock()
	defer s.mu.Unlock()
	if account, ok := s.accounts[o]; ok {
		return account
	}
	// The queues of the installation are those of the tenant of its API key:
	// its account has to work on the same ones. An account of another tenant
	// than the owner's would work on that tenant's queues, and gets no token
	// that is used.
	tenant := func(ctx context.Context) (string, error) {
		if !o.platform {
			return o.tenant, nil
		}
		token, err := s.producer(platform)(ctx, "")
		if err != nil {
			return "", err
		}
		return tikti.TokenTenant(token)
	}
	account := &tikti.Account{
		AccountsURL: s.worker.accountsURL,
		Client:      s.client,
		Now:         func() time.Time { return s.now() },
		APIKey:      s.worker.installationKey,
		Credential:  func(ctx context.Context) (string, error) { return s.workerAccount(ctx, o) },
		Tenant:      tenant,
		Audience:    workerAudience,
		Scopes:      workerScopes,
	}
	s.accounts[o] = account
	return account
}

func (s *tokenSource) credential(ctx context.Context, o owner) (string, error) {
	if o.platform {
		return s.platform, nil
	}
	return s.tenantSecret(ctx, o, "credential", TenantCredentialPath, "a Tikti API key for its codeQ audience")
}

func (s *tokenSource) workerAccount(ctx context.Context, o owner) (string, error) {
	if o.platform {
		return s.worker.installationAccount()
	}
	return s.tenantSecret(ctx, o, "worker account", TenantWorkerPath,
		"the e-mail address and the password of an account of the tenant in Tikti, as address:password,")
}

// tenantSecret reads a credential of a tenant for codeQ from its secrets.
// what names the credential, and store says what the secret has to hold.
func (s *tokenSource) tenantSecret(ctx context.Context, o owner, what, path, store string) (string, error) {
	if o.tenant == "" {
		return "", cserrors.New(cserrors.CSCodeQNotConnected, "a tenant is required to use a codeQ queue")
	}
	value, err := s.secrets.Get(ctx, o.tenant, secrets.SecretRef{Name: "codeq_" + strings.ReplaceAll(what, " ", "_"), Path: path})
	if err != nil {
		var cserr *cserrors.CSError
		if errors.As(err, &cserr) && cserr.Code == cserrors.CSSecretNotFound {
			return "", cserrors.New(cserrors.CSCodeQNotConnected,
				fmt.Sprintf("tenant %s has no codeQ %s: store %s in the secret %q", o.tenant, what, store, path))
		}
		return "", cserrors.Wrap(cserrors.CSSecretUnavailable, "read codeQ "+what+" of tenant "+o.tenant, err)
	}
	if value = strings.TrimSpace(value); value == "" {
		return "", cserrors.New(cserrors.CSCodeQNotConnected, "the codeQ "+what+" of tenant "+o.tenant+" is empty")
	}
	return value, nil
}
