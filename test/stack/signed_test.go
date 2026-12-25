//go:build stack

package stack

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
)

// newSDKOf returns a client of the Go SDK for tenant, with the API key of
// one of its principals.
func newSDKOf(t *testing.T, in *installation, tenant, key string) *client.Client {
	t.Helper()
	tokens, err := client.NewAPIKeySource(key, client.APIKeyOptions{BaseURL: in.control})
	if err != nil {
		t.Fatal(err)
	}
	cl, err := client.New(client.Options{BaseURL: in.control, GatewayURL: in.gateway, Tenant: tenant, TokenSource: tokens})
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

// The whole life of a signing key on the real stack, as the principal that
// may rotate and revoke the keys of its tenant. A publish that the SDK signs
// with the key of the tenant is accepted, and so is one that cs signs with
// the key file its rotation wrote; the versions carry the signature and run.
// The private half of another key, under the name of the tenant's, signs
// nothing. After a rotation the versions of the earlier key still run, and
// the earlier key signs no more. After its revocation they run no more,
// while those of the key that replaced it do.
func TestASignedVersionIsPublishedAndRunsOnTheStack(t *testing.T) {
	in := install(t)
	ctx := context.Background()
	tenant := stackEnv(t, "SOUS_STACK_ADMIN_TENANT")
	credential := stackEnv(t, "SOUS_STACK_ADMIN_CREDENTIAL")
	sdk := newSDKOf(t, in, tenant, credential)
	c := newCLI(t, in)
	c.ok("auth", "login", "--api-url", in.control, "--credential-file", c.file("keys/admin", credential))

	// cs rotates, and writes the key pair where cs fn deploy reads it.
	keyFile := filepath.Join(c.home, "keys", "tenant.key")
	c.ok("signing-key", "rotate", "--out", keyFile)
	first := readSigningKey(t, keyFile)
	if active, err := sdk.SigningKeys.Active(ctx); err != nil || active.KID != first.KID {
		t.Fatalf("the active key after the rotation: %+v, %v; cs wrote %s", active, err, first.KID)
	}
	// Whatever happens, the tenant ends without a key that signs.
	t.Cleanup(func() {
		if active, err := sdk.SigningKeys.Active(ctx); err == nil && active.RevokedAtMS == 0 {
			_, _ = sdk.SigningKeys.Revoke(ctx, active.KID)
		}
	})

	// The versions let the principal of the test invoke them.
	roles := []string{"cs:function:invoke:api", "cs:function:invoke:http"}
	config := api.VersionConfig{Authz: api.VersionAuthz{InvokeHTTPRoles: roles}}
	name := fmt.Sprintf("signed_ok_%d", time.Now().UnixNano())
	dir := filepath.Join(c.home, name)
	c.ok("fn", "init", dir)
	t.Cleanup(func() { _ = sdk.Functions.Delete(ctx, name) })
	signedBy := func(version int64) string {
		t.Helper()
		v, err := sdk.Versions.Get(ctx, name, version)
		if err != nil {
			t.Fatal(err)
		}
		if v.Signature == nil {
			return ""
		}
		return v.Signature.KID
	}
	runs := func(version int64) error {
		res, err := sdk.Invocations.Sync(ctx, name, api.InvokeRef{Version: version}, map[string]any{})
		if err != nil {
			return err
		}
		if res.Status != "success" {
			return fmt.Errorf("version %d ended as %s: %+v", version, res.Status, res.Error)
		}
		return nil
	}

	// The SDK signs with the key of the tenant.
	c.file(name+"/function.js", source(1))
	bySDK, err := sdk.Functions.Deploy(ctx, dir, client.DeployOptions{Name: name, Alias: "prod", Config: config, Sign: client.Ed25519Signer(first.KID, first.PrivateKey)})
	if err != nil {
		t.Fatalf("a publish the SDK signed with the key of the tenant: %v", err)
	}
	v1 := bySDK.Version.Version
	if kid := signedBy(v1); kid != first.KID {
		t.Fatalf("version %d carries the signature of %q, want %s", v1, kid, first.KID)
	}
	if err := runs(v1); err != nil {
		t.Fatalf("the version the SDK signed: %v", err)
	}

	// cs signs with the key file.
	c.file(name+"/function.js", source(2))
	var byCLI struct {
		Version int64 `json:"version"`
	}
	c.json(&byCLI, "fn", "deploy", dir, "--sign-key", keyFile, "--alias", "prod", "--invoke-http-roles", strings.Join(roles, ","))
	v2 := byCLI.Version
	if v2 <= v1 {
		t.Fatalf("cs fn deploy --sign-key made version %d after version %d", v2, v1)
	}
	if kid := signedBy(v2); kid != first.KID {
		t.Fatalf("version %d, which cs signed, carries the signature of %q, want %s", v2, kid, first.KID)
	}
	if err := runs(v2); err != nil {
		t.Fatalf("the version cs signed: %v", err)
	}

	// The private half of another key signs nothing under the name of the
	// tenant's key.
	_, stranger, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	c.file(name+"/function.js", source(3))
	_, err = sdk.Functions.Deploy(ctx, dir, client.DeployOptions{Name: name, Config: config, Sign: client.Ed25519Signer(first.KID, stranger)})
	if got := client.ErrorCodeOf(err); got != api.CodeSignatureInvalid {
		t.Fatalf("a publish signed with another private key was answered %q (%v), want %s", got, err, api.CodeSignatureInvalid)
	}

	// A rotation: what the earlier key signed still runs, and it signs no
	// more.
	second, err := sdk.SigningKeys.Rotate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := runs(v1); err != nil {
		t.Fatalf("a version of the key that a rotation replaced: %v", err)
	}
	_, err = sdk.Functions.Deploy(ctx, dir, client.DeployOptions{Name: name, Config: config, Sign: client.Ed25519Signer(first.KID, first.PrivateKey)})
	if got := client.ErrorCodeOf(err); got != api.CodeSignatureInvalid {
		t.Fatalf("a publish signed with the replaced key was answered %q (%v), want %s", got, err, api.CodeSignatureInvalid)
	}
	bySecond, err := sdk.Functions.Deploy(ctx, dir, client.DeployOptions{Name: name, Config: config, Sign: client.Ed25519Signer(second.KID, second.PrivateKey)})
	if err != nil {
		t.Fatalf("a publish signed with the key of the rotation: %v", err)
	}
	v3 := bySecond.Version.Version
	if kid := signedBy(v3); kid != second.KID {
		t.Fatalf("version %d carries the signature of %q, want %s", v3, kid, second.KID)
	}

	// The revocation of the earlier key: its versions run no more, and
	// those of the key that replaced it do.
	revoked, err := sdk.SigningKeys.Revoke(ctx, first.KID)
	if err != nil || revoked.RevokedAtMS == 0 {
		t.Fatalf("the revocation of %s: %+v, %v", first.KID, revoked, err)
	}
	for _, version := range []int64{v1, v2} {
		// An invoker that verified the signature a moment ago may answer
		// once more from what it remembers.
		in.eventually(fmt.Sprintf("refusing version %d, signed by a revoked key", version), func() error {
			_, err := sdk.Invocations.Sync(ctx, name, api.InvokeRef{Version: version}, map[string]any{})
			switch got := client.ErrorCodeOf(err); {
			case err == nil:
				return errors.New("the version ran")
			case got != api.CodeSignatureInvalid:
				return fmt.Errorf("answered %q, want %s: %w", got, api.CodeSignatureInvalid, err)
			}
			return nil
		})
	}
	if err := runs(v3); err != nil {
		t.Fatalf("a version of the key that is still good, after the other was revoked: %v", err)
	}
}

// readSigningKey reads the key pair that cs signing-key rotate --out wrote.
func readSigningKey(t *testing.T, path string) api.RotatedSigningKey {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Fatalf("the key file has mode %o, want 600", mode)
	}
	var key api.RotatedSigningKey
	if err := json.Unmarshal(raw, &key); err != nil || key.KID == "" || len(key.PrivateKey) == 0 {
		t.Fatalf("%s is not a key pair: %v", path, err)
	}
	return key
}
