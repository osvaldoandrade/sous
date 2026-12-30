package codeq

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/codeq/pkg/adminclient"
	"github.com/osvaldoandrade/codeq/pkg/auth"
	codeqconfig "github.com/osvaldoandrade/codeq/pkg/config"
	"github.com/osvaldoandrade/codeq/pkg/producerclient"
	"github.com/osvaldoandrade/codeq/pkg/server"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
)

// The tests of this package run against a codeQ in the process of the test,
// the server of the module that go.mod names, and against an identity
// provider that issues tokens the way Tikti does. What Tikti itself answers
// is covered by stack_test.go.

// installationKey is the API key of the identity provider's installation.
const installationKey = "installation-key"

// identity plays Tikti. It gives the token of the audience of codeQ's
// producers to the API key tk_<tenant>, with the scopes after its second
// colon if there are any (tk_<tenant>:<scope>,<scope>). It signs the account
// worker@<tenant> in with the password "pw", and exchanges the sign-in for a
// token that lists event types. It is also how codeQ learns whose a token is.
type identity struct {
	url string

	mu     sync.Mutex
	issued map[string]*auth.Claims
	// signIns and exchanges are the requests of accounts that were answered
	// with a token, and limited makes the next sign-ins fail with a limit.
	signIns   []string
	exchanges []exchange
	limited   int
}

// exchange is one token exchange that the identity provider answered.
type exchange struct {
	tenant, audience string
	scopes, events   []string
}

func (i *identity) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	switch r.Method + " " + r.URL.Path {
	case "POST /v1/oauth2/token":
		form, _ := url.ParseQuery(string(body))
		tenant, scopes, _ := strings.Cut(strings.TrimPrefix(form.Get("client_secret"), "tk_"), ":")
		if !strings.HasPrefix(form.Get("client_secret"), "tk_") || tenant == "" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"invalid_client"}`)
			return
		}
		claims := &auth.Claims{Subject: "apikey:" + tenant, Audience: []string{"codeq-producer"}, Raw: map[string]any{"tid": tenant}}
		if scopes != "" {
			claims.Scopes = strings.Split(scopes, ",")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": i.issue(claims), "expires_in": 600})
	case "POST /v1/accounts/signInWithPassword":
		var in struct{ Email, Password string }
		_ = json.Unmarshal(body, &in)
		tenant, isWorker := strings.CutPrefix(in.Email, "worker@")
		i.mu.Lock()
		limited := i.limited > 0
		if limited {
			i.limited--
		}
		i.mu.Unlock()
		switch {
		case r.Header.Get("X-API-Key") != installationKey:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"Invalid or missing API key"}`)
		case limited:
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":"too many attempts"}`)
		case !isWorker || in.Password != "pw":
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"invalid credentials"}`)
		default:
			i.mu.Lock()
			i.signIns = append(i.signIns, tenant)
			i.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"idToken": "signed-in:" + tenant, "expiresIn": 3600})
		}
	case "POST /v1/accounts/token/exchange":
		var in struct {
			IDToken, Audience, TenantID string
			Scopes, EventTypes          []string
		}
		_ = json.Unmarshal(body, &in)
		home, signedIn := strings.CutPrefix(in.IDToken, "signed-in:")
		switch {
		case r.Header.Get("X-API-Key") != installationKey || !signedIn:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"invalid token"}`)
		case in.TenantID != home && home != "roaming":
			// An account gets tokens of its own tenant only. The account
			// "roaming" gets one of its own tenant whatever it asks for,
			// which Tikti does not do: a test of what Sous checks itself.
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":"invalid tenant"}`)
		case len(in.EventTypes) == 0:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":"invalid argument"}`)
		default:
			i.mu.Lock()
			i.exchanges = append(i.exchanges, exchange{tenant: home, audience: in.Audience, scopes: in.Scopes, events: in.EventTypes})
			i.mu.Unlock()
			claims := &auth.Claims{
				Subject: "worker-of-" + home, Audience: []string{in.Audience}, Scopes: in.Scopes, EventTypes: in.EventTypes,
				Raw: map[string]any{"tid": home},
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"accessToken": i.issue(claims), "expiresIn": 3600})
		}
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// issue returns a new token with the claims, in the form of a JWT, and
// remembers whose it is.
func (i *identity) issue(claims *auth.Claims) string {
	i.mu.Lock()
	defer i.mu.Unlock()
	payload, _ := json.Marshal(map[string]any{"tid": claims.Raw["tid"], "aud": claims.Audience[0], "n": len(i.issued)})
	token := "h." + base64.RawURLEncoding.EncodeToString(payload) + ".s"
	i.issued[token] = claims
	return token
}

// exchanged returns the token exchanges of the accounts of a tenant.
func (i *identity) exchanged(tenant string) []exchange {
	i.mu.Lock()
	defer i.mu.Unlock()
	var of []exchange
	for _, e := range i.exchanges {
		if e.tenant == tenant {
			of = append(of, e)
		}
	}
	return of
}

// signedIn returns how often an account of the tenant signed in.
func (i *identity) signedIn(tenant string) int {
	i.mu.Lock()
	defer i.mu.Unlock()
	n := 0
	for _, t := range i.signIns {
		if t == tenant {
			n++
		}
	}
	return n
}

// audience is how codeQ checks the tokens of one of its two audiences.
type audience struct {
	of   *identity
	name string
}

func (a audience) Validate(token string) (*auth.Claims, error) {
	a.of.mu.Lock()
	defer a.of.mu.Unlock()
	claims, ok := a.of.issued[token]
	if !ok || !slices.Contains(claims.Audience, a.name) {
		return nil, errors.New("the token is not of the audience " + a.name)
	}
	return claims, nil
}

// world is what the tests share: the identity provider and codeQ.
var world struct {
	identity *identity
	// queue is the URL of codeQ's HTTP API, and workers and producers the
	// addresses of its streams.
	queue, workers, producers string
}

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	world.identity = &identity{issued: map[string]*auth.Claims{}}
	tikti := httptest.NewServer(world.identity)
	defer tikti.Close()
	world.identity.url = tikti.URL

	data, err := os.MkdirTemp("", "sous-codeq-test")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(data) }()
	ports := freePorts(3)
	world.queue = fmt.Sprintf("http://127.0.0.1:%d", ports[0])
	world.workers, world.producers = fmt.Sprintf("127.0.0.1:%d", ports[1]), fmt.Sprintf("127.0.0.1:%d", ports[2])
	settings := &codeqconfig.Config{
		Port: ports[0], Timezone: "UTC", LogLevel: "error", LogFormat: "json", Env: "dev",
		DefaultLeaseSeconds: 60, RequeueInspectLimit: 50, MaxAttemptsDefault: 5,
		BackoffPolicy: "fixed", BackoffBaseSeconds: 1, BackoffMaxSeconds: 3,
		WebhookHmacSecret: "secret", WorkerAudience: "codeq-worker",
		ResultWebhookMaxAttempts: 3, ResultWebhookBaseBackoffSeconds: 1, ResultWebhookMaxBackoffSeconds: 2,
		PersistenceProvider: "pebble", PersistenceConfig: json.RawMessage(fmt.Sprintf(`{"path":%q}`, data)),
		WorkerStreamAddr: world.workers, ProducerStreamAddr: world.producers,
	}
	if err := settings.Validate(); err != nil {
		panic(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- server.Run(ctx, server.WithConfig(settings),
			server.WithProducerValidator(audience{world.identity, "codeq-producer"}),
			server.WithWorkerValidator(audience{world.identity, "codeq-worker"}))
	}()
	if err := listening(served, world.queue+"/version"); err != nil {
		panic(err)
	}
	code := m.Run()
	stop()
	if err := <-served; err != nil {
		fmt.Fprintln(os.Stderr, "codeQ stopped with:", err)
		return 1
	}
	return code
}

// freePorts returns n ports of this machine that nothing listens on.
func freePorts(n int) []int {
	ports := make([]int, n)
	for i := range ports {
		l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			panic(err)
		}
		defer func() { _ = l.Close() }()
		ports[i] = l.Addr().(*net.TCPAddr).Port
	}
	return ports
}

// listening waits until the server answers at url, or has stopped.
func listening(served <-chan error, url string) error {
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		select {
		case err := <-served:
			return fmt.Errorf("codeQ did not start: %w", err)
		default:
		}
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
			return nil
		}
	}
	return errors.New("codeQ does not answer")
}

// tenantOf returns the name of a tenant that only this test uses, so that
// the tests share the server and nothing else.
func tenantOf(t *testing.T, name string) string {
	t.Helper()
	return strings.ToLower(name) + "-" + fmt.Sprintf("%x", time.Now().UnixNano())
}

// setup changes the configuration of a provider before it is built.
type setup func(*config.Config)

// overHTTP has the provider use codeQ's HTTP API alone, as it does with a
// codeQ whose streams are off.
func overHTTP(cfg *config.Config) {
	cfg.Plugins.Messaging.CodeQ.WorkerStreamAddr, cfg.Plugins.Messaging.CodeQ.ProducerStreamAddr = "", ""
}

// newProvider returns a provider of an installation whose own tenant is
// platformTenant, with the credentials of the tenants given: for each, the
// API key and the account of its consumers.
func newProvider(t *testing.T, platformTenant string, tenants []string, changes ...setup) *Provider {
	t.Helper()
	cfg := config.Config{}
	cfg.Plugins.AuthN.Tikti.IssuerURL = world.identity.url
	cfg.Plugins.AuthN.Tikti.APIKey = installationKey
	queue := &cfg.Plugins.Messaging.CodeQ
	queue.BaseURL = world.queue
	queue.WorkerStreamAddr, queue.ProducerStreamAddr = world.workers, world.producers
	queue.TokenURL = world.identity.url + "/v1/oauth2/token"
	queue.Credential = "tk_" + platformTenant + ":codeq:schedules:manage"
	queue.Worker.AccountsURL = world.identity.url + "/v1/accounts"
	queue.Worker.Account = "worker@" + platformTenant + ":pw"
	queue.Topics.Invoke, queue.Topics.DLQInvoke, queue.Topics.Schedule = "cs.invoke", "cs.dlq.invoke", "cs.schedule"
	cfg.Plugins.Secrets.Driver = "memory"
	cfg.Plugins.Secrets.Memory.Seed = map[string]string{}
	for _, tenant := range tenants {
		cfg.Plugins.Secrets.Memory.Seed[tenant+"/"+TenantCredentialPath] = "tk_" + tenant
		cfg.Plugins.Secrets.Memory.Seed[tenant+"/"+TenantWorkerPath] = "worker@" + tenant + ":pw"
	}
	for _, change := range changes {
		change(&cfg)
	}
	tenantSecrets, err := memory.NewFromConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	built, err := NewFromConfig(cfg, tenantSecrets)
	if err != nil {
		t.Fatal(err)
	}
	p := built.(*Provider)
	// A consumer that a test stops has nothing to wait for but its handlers.
	p.drain = 5 * time.Second
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// operator returns clients of codeQ with a token of the tenant that may do
// everything there: what a test looks at codeQ with, beside the provider.
func operator(t *testing.T, tenant string) (*producerclient.Client, *adminclient.Client) {
	t.Helper()
	token := world.identity.issue(&auth.Claims{
		Subject: "operator", Audience: []string{"codeq-producer"}, Scopes: []string{"codeq:admin"}, Raw: map[string]any{"tid": tenant},
	})
	producer, err := producerclient.New(producerclient.Config{HTTPBaseURL: world.queue, Token: token, Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	admin, err := adminclient.New(adminclient.Config{HTTPBaseURL: world.queue, Token: token, Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = producer.Close()
		_ = admin.Close()
	})
	return producer, admin
}

// within returns a context that ends with the test, or after d.
func within(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

// await returns the next value of ch, and fails the test when none comes.
func await[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(20 * time.Second):
		t.Fatalf("no %s", what)
		panic("unreachable")
	}
}
