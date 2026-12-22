package cli

import (
	"context"
	"crypto/ed25519"
	"encoding/json"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
)

// signFunc signs a publish, as client.DeployOptions.Sign does.
type signFunc = func(context.Context, client.SignRequest) (string, error)

// loadSigner returns the signer of the key file at path, which cs
// signing-key rotate --out writes: the key pair as the control plane answers
// a rotation. The SDK signs with it.
func loadSigner(path string) (signFunc, error) {
	raw, err := readFile(path)
	if err != nil {
		return nil, failure.Wrap(err, "could not read the signing key "+path, "")
	}
	var key api.RotatedSigningKey
	if err := json.Unmarshal(raw, &key); err != nil || key.KID == "" || len(key.PrivateKey) == 0 {
		return nil, failure.Usage(path+" is not a signing key", "write one with cs signing-key rotate --out "+path)
	}
	return client.Ed25519Signer(key.KID, ed25519.PrivateKey(key.PrivateKey)), nil
}
