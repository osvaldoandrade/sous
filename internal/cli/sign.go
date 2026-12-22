package cli

import (
	"encoding/json"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// keyFile is the file cs signing-key rotate --out writes: the key pair as
// the control plane answers the rotation.
type keyFile = api.RotatedSigningKey

// signer signs publishes with the private key of a key file.
type signer struct {
	kid     string
	private []byte
}

// loadSigner reads the key file at path.
func loadSigner(path string) (*signer, error) {
	raw, err := readFile(path)
	if err != nil {
		return nil, failure.Wrap(err, "could not read the signing key "+path, "")
	}
	var key keyFile
	if err := json.Unmarshal(raw, &key); err != nil || key.KID == "" || len(key.PrivateKey) == 0 {
		return nil, failure.Usage(path+" is not a signing key", "write one with cs signing-key rotate --out "+path)
	}
	return &signer{kid: key.KID, private: key.PrivateKey}, nil
}

// sign returns the X-CS-Signature of the publish req of a function whose
// manifest is m. The signature covers what the version is stored with: the
// configuration of the publish, with the limits and the capabilities of the
// manifest where it leaves them out.
func (s *signer) sign(req client.SignRequest, m domain.Manifest) (string, error) {
	if len(m.Imports) > 0 {
		return "", failure.Usage("cs cannot sign a function whose manifest declares imports",
			"the publish freezes the imports into the bundle, whose digest the signature covers; sign it with the REST API")
	}
	var cfg domain.VersionConfig
	raw, err := json.Marshal(req.Config)
	if err == nil {
		err = json.Unmarshal(raw, &cfg)
	}
	if err != nil {
		return "", failure.Wrap(err, "could not read the configuration to sign", "")
	}
	cfg = cfg.WithManifestDefaults(m)
	payload, err := signing.VersionPayload(s.kid, req.Draft.SHA256, req.Tenant, req.Namespace, req.Function, cfg)
	if err != nil {
		return "", failure.Wrap(err, "could not sign the publish", "")
	}
	sig := signing.Sign(payload, s.private)
	if sig == nil {
		return "", failure.Usage("the signing key of "+s.kid+" is not an Ed25519 private key", "")
	}
	return signing.Header(s.kid, sig), nil
}
