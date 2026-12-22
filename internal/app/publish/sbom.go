package publish

import (
	"fmt"

	"github.com/osvaldoandrade/sous/internal/sbom"
)

// buildSBOM builds the CycloneDX 1.5 SBOM of a version about to be published
// (E5.03), from the files of the draft, which are already decoded. An error
// fails the publish: regulated tenants would rather see that than discover a
// version without supply-chain metadata during an audit. See
// wiki/Operators-Security.md "Supply chain artifacts".
func buildSBOM(c candidate, version int64) ([]byte, error) {
	runtime, runtimeVersion := sbom.RuntimeFromManifest(c.manifest)
	doc, err := sbom.Build(sbom.Input{
		Tenant:         c.id.Tenant,
		Namespace:      c.id.Namespace,
		Function:       c.id.Name,
		Version:        version,
		Runtime:        runtime,
		RuntimeVersion: runtimeVersion,
		BundleSHA256:   c.bundle.sha,
		BundleSize:     len(c.bundle.bytes),
		Files:          c.files,
	})
	if err != nil {
		// Nothing the publisher sent makes the document fail: the server does.
		return nil, fmt.Errorf("build the sbom: %w", err)
	}
	return doc, nil
}
