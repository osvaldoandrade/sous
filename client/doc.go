// Package client is the Go SDK of Sous: a client of the v1 HTTP API of the
// control plane and the gateway, built on the types of package api.
//
// sdk/README.md is the design that the Go, TypeScript and Rust SDKs share:
// the options of a client, its tokens, errors, retries and lists, and the
// method of each operation of api/openapi/openapi.yaml.
//
// # The client
//
// New returns a Client of a control plane, for a tenant and a namespace:
//
//	c, err := client.New(client.Options{
//		BaseURL:     "http://localhost:8080",
//		Tenant:      "acme",
//		TokenSource: client.StaticToken(token),
//	})
//
// Its services group the calls by resource: c.Functions.Create,
// c.Invocations.Sync, c.Logs.Follow. WithTenant and WithNamespace return
// copies of the client that differ in that one field. Every call takes a
// context, and ends with it.
//
// A call takes options after its arguments, such as IdempotencyKey, which
// makes it take effect once whatever the number of times it is sent.
//
// # Tokens
//
// A TokenSource gives the bearer token of a call. StaticToken is a fixed
// token. An APIKeySource exchanges a Tikti API key of the tenant for access
// tokens, at the token URL of the installation, which GET /v1/auth/provider
// names, and renews them before they expire. A call answered with 401 asks a
// TokenRefresher, such as an APIKeySource, for a new token once, and is then
// sent once more.
//
// # Errors
//
// Every answer outside 2xx is an *APIError, whose Code is the CS_* code of
// the error envelope; IsNotFound, IsConflict and ErrorCodeOf read it. An
// answer that is not an envelope, such as the HTML of a proxy, is an
// *APIError with the code CS_INTERNAL. A network failure is the error of
// net/http, wrapped. A function that ran and failed is no error:
// Invocations.Sync returns its outcome.
//
// # Retries
//
// A call is repeated only when repeating it cannot do the work twice: a call
// with an IdempotencyKey, a GET, PUT or DELETE of the control plane, or a
// GET or HEAD through the gateway, whose other methods reach a function that
// may not be idempotent. It is repeated after a network failure without an
// answer and after 429 or 503, which say that nothing ran (through the
// gateway, only the gateway's own), waiting for the Retry-After of the
// answer or for an exponential backoff with jitter; never after 500 or 504.
// RetryPolicy sets the number of attempts, 3 by default.
//
// # Lists
//
// Every list has two methods: ListPage reads one page, and List yields every
// item, page after page, as an iter.Seq2:
//
//	for fn, err := range c.Functions.List(ctx, client.ListOptions{}) {
//		if err != nil {
//			return err
//		}
//		fmt.Println(fn.Name)
//	}
//
// The log of an activation pages by line offsets: Logs.ListPage returns a
// page as the operation answers it, an api.ActivationLogs, and Logs.List and
// Logs.Follow yield its lines as api.LogEntry, each with its offset.
//
// # Dependencies
//
// The package depends on the standard library and package api alone.
package client
