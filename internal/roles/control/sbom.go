package control

// SBOM handler for cs-control.
//
// E5.03 (#15) requires every published version to carry a CycloneDX 1.5
// Software Bill of Materials so regulated tenants can answer "what is
// inside this version, and who signed it?" The publish path stores the
// SBOM with the version (see buildSBOM below) and this file exposes the
// read endpoint:
//
//   GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}/sbom
//
// Authorization reuses the existing cs:function:read role check so the
// same callers that can introspect a version metadata record can also
// fetch its SBOM. Versions that do not exist return 404 CS_NOT_FOUND
// rather than a synthesized empty body.

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/sbom"
)

// getVersionSBOM serves the persisted CycloneDX 1.5 SBOM for a
// published version. The response is the raw JSON document with the
// IANA CycloneDX content type so downstream scanners can stream the
// body directly into their parsers.
func (s *server) getVersionSBOM(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	version, err := strconv.ParseInt(chi.URLParam(r, "version"), 10, 64)
	if err != nil {
		version = 0 // not a number: refused as invalid, like any version below 1
	}
	raw, err := s.functionService().SBOM(r.Context(), functions.ID{Tenant: tenant, Namespace: namespace, Name: name}, version)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	w.Header().Set("Content-Type", sbom.ContentType)
	w.WriteHeader(http.StatusOK)
	// The body is the CycloneDX JSON the publish built and stored, served
	// as application/vnd.cyclonedx+json, which no browser renders as HTML.
	_, _ = w.Write(raw) //nolint:gosec // G705: stored JSON under a non-HTML content type, not a reflected value.
}

// buildSBOM builds the CycloneDX SBOM of a version that is about to be
// published. An error fails the publish: regulated tenants would rather see
// that than discover a version without supply-chain metadata during an audit.
//
// files is the canonical, already-decoded file map the publish handler
// built from the draft; passing it directly avoids a redundant tar
// extraction on the publish hot path.
func buildSBOM(tenant, namespace, function string, version int64, manifest domain.Manifest, files map[string][]byte, bundleSize int, bundleSHA256 string) ([]byte, error) {
	runtime, runtimeVersion := sbom.RuntimeFromManifest(manifest)
	doc, err := sbom.Build(sbom.Input{
		Tenant:         tenant,
		Namespace:      namespace,
		Function:       function,
		Version:        version,
		Runtime:        runtime,
		RuntimeVersion: runtimeVersion,
		BundleSHA256:   bundleSHA256,
		BundleSize:     bundleSize,
		Files:          files,
	})
	if err != nil {
		// Nothing the publisher sent makes the document fail: the server does.
		return nil, fmt.Errorf("build the sbom: %w", err)
	}
	return doc, nil
}
