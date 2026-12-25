package client_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
)

// A client of a control plane, for a tenant, with an access token issued
// elsewhere.
func Example() {
	c, err := client.New(client.Options{
		BaseURL:     "http://localhost:8080",
		GatewayURL:  "http://localhost:8081",
		Tenant:      "acme",
		Namespace:   "payments",
		TokenSource: client.StaticToken(os.Getenv("SOUS_TOKEN")),
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	result, err := c.Invocations.Sync(ctx, "reconcile", api.InvokeRef{Alias: "prod"}, map[string]any{"order_id": "o_42"})
	cancel()
	if err != nil {
		log.Fatal(err) // the platform failed, or refused the call
	}
	// A function that ran and failed is no error: its status says so.
	if result.Status != "success" && result.Error != nil {
		log.Fatalf("activation %s: %s: %s", result.ActivationID, result.Error.Type, result.Error.Message)
	}
	fmt.Println(result.Status)
}

// A client that exchanges a Tikti API key for access tokens, and renews them.
// The control plane names the token URL; Auth.Whoami tells the tenant of the
// key, and WithTenant returns a client of it.
func ExampleNewAPIKeySource() {
	tokens, err := client.NewAPIKeySource(os.Getenv("SOUS_API_KEY"), client.APIKeyOptions{BaseURL: "http://localhost:8080"})
	if err != nil {
		log.Fatal(err)
	}
	c, err := client.New(client.Options{BaseURL: "http://localhost:8080", TokenSource: tokens})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	who, err := c.Auth.Whoami(ctx)
	if err != nil {
		log.Fatal(err)
	}
	c = c.WithTenant(who.Tenant)
	fmt.Println("logged in as", who.Sub, "of", c.Tenant())
}

// The token of an API key with when it expires, for a program that stores
// the token or hands it to another tool.
func ExampleAPIKeySource_AccessToken() {
	tokens, err := client.NewAPIKeySource(os.Getenv("SOUS_API_KEY"), client.APIKeyOptions{BaseURL: "http://localhost:8080"})
	if err != nil {
		log.Fatal(err)
	}
	token, err := tokens.AccessToken(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("a token until", token.ExpiresAt.Format(time.RFC3339))
}

// Every function of the namespace, page after page.
func ExampleFunctionsService_List() {
	c, err := client.New(client.Options{BaseURL: "http://localhost:8080", Tenant: "acme", TokenSource: client.StaticToken(os.Getenv("SOUS_TOKEN"))})
	if err != nil {
		log.Fatal(err)
	}
	for fn, err := range c.Functions.List(context.Background(), client.ListOptions{Limit: 100}) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(fn.Name, fn.Runtime)
	}
}

// Deploy publishes the function in a directory, as cs fn deploy does, and
// points the alias prod at the new version.
func ExampleFunctionsService_Deploy() {
	c, err := client.New(client.Options{BaseURL: "http://localhost:8080", Tenant: "acme", TokenSource: client.StaticToken(os.Getenv("SOUS_TOKEN"))})
	if err != nil {
		log.Fatal(err)
	}
	result, err := c.Functions.Deploy(context.Background(), "./reconcile", client.DeployOptions{
		Alias:  "prod",
		Config: api.VersionConfig{Authz: api.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}}},
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s version %d is %s\n", result.Function.Name, result.Version.Version, result.Alias)
}

// An asynchronous invocation, waited for. The key makes the call take effect
// once, so the client may repeat it after a failure.
func ExampleInvocationsService_Async() {
	c, err := client.New(client.Options{BaseURL: "http://localhost:8080", Tenant: "acme", TokenSource: client.StaticToken(os.Getenv("SOUS_TOKEN"))})
	if err != nil {
		log.Fatal(err)
	}
	wait := func(ctx context.Context) (api.Activation, error) {
		queued, err := c.Invocations.Async(ctx, "reconcile", api.InvokeRef{Alias: "prod"}, nil, client.IdempotencyKey(client.NewIdempotencyKey()))
		if err != nil {
			return api.Activation{}, err
		}
		return c.Invocations.Wait(ctx, queued.ActivationID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	activation, err := wait(ctx)
	cancel()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(activation.Status)
}

// The log of an activation, line by line, while it runs.
func ExampleLogsService_Follow() {
	c, err := client.New(client.Options{BaseURL: "http://localhost:8080", Tenant: "acme", TokenSource: client.StaticToken(os.Getenv("SOUS_TOKEN"))})
	if err != nil {
		log.Fatal(err)
	}
	for entry, err := range c.Logs.Follow(context.Background(), os.Getenv("ACTIVATION_ID"), client.ListOptions{}) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(entry.Line)
	}
}

// A request to a function through the HTTP gateway. The answer is the
// function's, whatever its status.
func ExampleInvocationsService_HTTP() {
	c, err := client.New(client.Options{
		BaseURL:     "http://localhost:8080",
		GatewayURL:  "http://localhost:8081",
		Tenant:      "acme",
		TokenSource: client.StaticToken(os.Getenv("SOUS_TOKEN")),
	})
	if err != nil {
		log.Fatal(err)
	}
	resp, err := c.Invocations.HTTP(context.Background(), client.WebRequest{
		Function: "reconcile",
		Ref:      "prod",
		Method:   http.MethodPost,
		Path:     "orders/42",
		Header:   http.Header{"Content-Type": {"application/json"}},
		Body:     []byte(`{"paid":true}`),
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(resp.StatusCode, string(resp.Body))
}

// An answer outside 2xx is an *APIError, whose code the helpers read.
func ExampleIsNotFound() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"CS_NOT_FOUND","message":"function not found","request_id":"req_1"}}`))
	}))
	defer srv.Close()
	c, err := client.New(client.Options{BaseURL: srv.URL, Tenant: "acme"})
	if err != nil {
		fmt.Println(err)
		return
	}

	_, err = c.Functions.Get(context.Background(), "missing")
	fmt.Println(client.IsNotFound(err))
	var apiErr *client.APIError
	if errors.As(err, &apiErr) {
		fmt.Println(apiErr.Status, apiErr.Code, apiErr.RequestID)
	}
	// Output:
	// true
	// 404 CS_NOT_FOUND req_1
}

// The lists of the API page with cursors; ListPage reads one page.
func ExampleActivationsService_ListPage() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Println(r.URL.Path, r.URL.Query().Encode())
		_, _ = w.Write([]byte(`{"items":[{"activation_id":"a1","status":"error"}],"next_cursor":"c2"}`))
	}))
	defer srv.Close()
	c, err := client.New(client.Options{BaseURL: srv.URL, Tenant: "acme"})
	if err != nil {
		fmt.Println(err)
		return
	}
	page, err := c.Activations.ListPage(context.Background(), client.ActivationListOptions{
		ListOptions: client.ListOptions{Limit: 20},
		Status:      "error",
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(page.Items[0].ActivationID, page.NextCursor)
	// Output:
	// /v1/tenants/acme/activations limit=20&status=error
	// a1 c2
}

// An activation as it is when it ended, or after half a minute if it runs
// longer: the server holds the answer while the activation runs.
func ExampleActivationsService_Get() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Println(r.URL.Path, r.URL.Query().Encode())
		_, _ = w.Write([]byte(`{"activation_id":"a1","status":"success"}`))
	}))
	defer srv.Close()
	c, err := client.New(client.Options{BaseURL: srv.URL, Tenant: "acme"})
	if err != nil {
		fmt.Println(err)
		return
	}
	activation, err := c.Activations.Get(context.Background(), "a1", client.Wait(30*time.Second))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(activation.Status)
	// Output:
	// /v1/tenants/acme/activations/a1 wait=30s
	// success
}

// The signature of a publish, as Deploy asks Sign for it: the example of
// wiki/Managing-Functions-Signing-and-SBOM.md, signed with the seed of its
// key. The 64-byte key that SigningKeys.Rotate returns signs alike.
func ExampleEd25519Signer() {
	seed := bytes.Repeat([]byte{1}, ed25519.SeedSize)
	sign := client.Ed25519Signer("kid_0123456789ab", seed)
	header, err := sign(context.Background(), client.SignRequest{
		Tenant:    "acme-dev",
		Namespace: "payments",
		Function:  "reconcile",
		Draft:     api.DraftUploaded{SHA256: "b5790eaab58e675da4a3732b7a53afea7b61c87bc3810b06772c64fae9f986ec"},
		Config: api.VersionConfig{
			TimeoutMS: 5000, MemoryMB: 128, MaxConcurrency: 4,
			Env: map[string]string{"MODE": "prod", "GREETING": "olá <world>"},
			Capabilities: map[string]any{
				"kv":    map[string]any{"prefixes": []string{"ctr:"}, "ops": []string{"get", "set"}},
				"codeq": map[string]any{"publish_topics": []string{"jobs.*"}},
				"http":  map[string]any{"allow_hosts": []string{"api.example.com"}, "timeout_ms": 2500},
			},
			Authz:   api.VersionAuthz{InvokeHTTPRoles: []string{"cs:function:invoke:http"}},
			Secrets: []string{"DB_URL=vault/payments#url"},
		},
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(header)
	// Output:
	// kid_0123456789ab:yB/TQJhpAsAK2HAHKKHuqJ+2Sxs/ZO/bYhNiewlMj1x9p8Sp7d2lPMyWglr+6soi5m+A4740m8xlnfxZTZsfAg==
}
