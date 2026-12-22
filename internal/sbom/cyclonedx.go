// Package sbom emits CycloneDX 1.5 JSON Software Bills of Materials for
// published function versions.
//
// The producer is intentionally hand-rolled on top of encoding/json so
// the platform takes on no third-party dependency for an output that
// belongs in regulated tenants' supply-chain audits. Determinism is the
// load-bearing property: every component slice is sorted by `bom-ref`
// before encoding, every map keyset is alphabetised, and the document
// `serialNumber` is derived from the bundle's `sha256` so replaying a
// publish for the same canonical bundle yields a byte-identical SBOM.
//
// The SBOM lists, at minimum:
//
//   - the `cs-js` runtime declared by the bundle manifest,
//   - every file that appears in the bundle (sha256, byte length),
//   - the signing identity recorded on the version, when present, and
//   - any import-map components recorded on the version metadata when
//     E5.01 ships them (see Input.Imports).
//
// See wiki/Operators-Security.md "Supply chain artifacts" and
// wiki/Developers-REST-API.md "Functions" for the public contract.
package sbom

import (
	"encoding/json"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// SpecVersion is the CycloneDX specification version emitted by Build.
// We pin to 1.5 deliberately: the schema is widely supported by
// downstream scanners and is the version called out in the E5.03 issue.
const SpecVersion = "1.5"

// ContentType is the IANA-registered media type for CycloneDX JSON. It
// is returned by the HTTP SBOM endpoint and embedded in client tooling
// expectations.
const ContentType = "application/vnd.cyclonedx+json; version=1.5"

// Import describes a single dependency declared by the bundle manifest,
// typically populated from the import map shipped with E5.01. It is
// intentionally permissive: callers that have only a name and version
// can leave Integrity and Source empty.
type Import struct {
	Name      string `json:"name"`
	Version   string `json:"version"`
	Integrity string `json:"integrity,omitempty"`
	Source    string `json:"source,omitempty"`
}

// SigningIdentity records the bundle signer attestation captured by
// E5.02. All fields are optional so unsigned bundles still produce a
// valid SBOM.
type SigningIdentity struct {
	KID         string `json:"kid,omitempty"`
	Algorithm   string `json:"algorithm,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
}

// Input is the resolved view of a published version that the SBOM
// emitter needs. Callers construct it from the parsed bundle and the
// stored VersionRecord/manifest; the SBOM emitter never reaches back
// into KV.
type Input struct {
	Tenant    string
	Namespace string
	Function  string
	Version   int64

	// Runtime identifies the runtime the bundle targets (e.g. "cs-js").
	// Combined with RuntimeVersion it becomes the "application" or
	// "framework" component listed in the SBOM.
	Runtime        string
	RuntimeVersion string

	// BundleSHA256 is the canonical bundle digest written into version
	// metadata and serves as the SBOM's deterministic anchor.
	BundleSHA256 string
	// BundleSize is the byte size of the canonical bundle archive. It
	// is reported as a property so downstream tooling can pre-allocate
	// scanners without re-fetching the bundle.
	BundleSize int

	// Files are the named bytes that compose the bundle, after canonical
	// extraction. Each file becomes a CycloneDX `file` component with
	// its own sha256 hash.
	Files map[string][]byte

	// Imports are dep declarations harvested from the manifest's import
	// map (populated by E5.01). When empty the SBOM lists only the file
	// components plus the runtime.
	Imports []Import

	// Signer is the bundle signer attestation surfaced by E5.02. Nil
	// signals an unsigned bundle and is encoded as an empty
	// `properties` entry rather than an error.
	Signer *SigningIdentity
}

// Build returns the canonical CycloneDX 1.5 JSON document for the
// supplied input. The output is deterministic: the same input bytes
// always produce the same SBOM bytes.
func Build(in Input) ([]byte, error) {
	if in.BundleSHA256 == "" {
		return nil, fmt.Errorf("sbom: BundleSHA256 is required")
	}
	if in.Runtime == "" {
		in.Runtime = "cs-js"
	}

	doc := newDocument(in)

	// Encode with MarshalIndent so the document is human-inspectable
	// (compliance reviewers commonly diff SBOMs by eye). The 2-space
	// indent matches the convention used by wiki/Reference-Schemas.md
	// examples; encoding/json walks struct fields in declaration order
	// so determinism is preserved.
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("sbom: marshal: %w", err)
	}
	return out, nil
}

// RuntimeFromManifest is a small helper that pulls the runtime and
// declared limits off of a parsed manifest so callers don't have to
// reach into FunctionManifest themselves.
func RuntimeFromManifest(m domain.Manifest) (runtime, version string) {
	// The manifest schema does not yet carry a runtime version string;
	// we report the manifest schema as the version so the SBOM still
	// pins a concrete identifier. When E3.x exposes a runtime version
	// the schema fallback can be replaced without an SBOM consumer
	// migration because the field is a free-form string.
	if m.Runtime == "" {
		return "cs-js", m.Schema
	}
	return m.Runtime, m.Schema
}
