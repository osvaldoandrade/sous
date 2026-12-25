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
// makes it take effect once whatever the number of times it is sent, or
// Wait, which holds a read of an activation until it ends.
//
// # Tokens
//
// A TokenSource gives the bearer token of a call. StaticToken is a fixed
// token. An APIKeySource exchanges a Tikti API key of the tenant for access
// tokens, at the token URL of the installation, which GET /v1/auth/provider
// names, and renews them before they expire. Its AccessToken gives the token
// with when it expires, for a caller that stores the token or shows how long
// it lasts. A call answered with 401 asks a TokenRefresher, such as an
// APIKeySource, for a new token once, and is then sent once more; when the
// renewal fails, the call fails with the error of the source.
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
// may not be idempotent. It is repeated after an attempt without a complete
// answer, a network failure or a body that broke off, and after 429 or 503,
// which say that nothing ran (through the gateway, only the gateway's own),
// waiting for the Retry-After of the answer or for an exponential backoff
// with jitter; never after 500 or 504, nor after an answer longer than the
// client reads. RetryPolicy sets the number of attempts, 3 by default.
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
// # Deploys and signatures
//
// Functions.Deploy publishes a function directory: it creates the function
// when it is missing, uploads manifest.json, the entry file and the files
// that imports name by path, and publishes the draft with the configuration
// the version is stored with, the manifest's limits and capabilities filled
// in as the server fills them in.
//
// An installation that requires signatures verifies the signature of a
// publish over that configuration and the bundle's sha256. DeployOptions.Sign
// is given exactly what the publish sends, and Ed25519Signer signs it with the
// key that SigningKeys.Rotate returned:
//
//	rotated, err := c.SigningKeys.Rotate(ctx)
//	// keep rotated.PrivateKey safe: it is in this answer only
//	result, err := c.Functions.Deploy(ctx, "./reconcile", client.DeployOptions{
//		Alias: "prod",
//		Sign:  client.Ed25519Signer(rotated.KID, rotated.PrivateKey),
//	})
//
// SigningPayload writes the bytes a signature signs, for a signer of its own.
// The publish of a manifest that declares imports adds them to the bundle, so
// its sha256 is not known before the publish: Deploy refuses to sign it.
//
// # Dependencies
//
// The package depends on the standard library and package api alone.
package client
