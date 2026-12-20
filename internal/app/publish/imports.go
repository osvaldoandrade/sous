package publish

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// frozenBundle is the canonical bundle of a version: the uploaded files plus
// the frozen deps/ and import-map.json.
type frozenBundle struct {
	bytes []byte
	sha   string
	size  int
}

// freezeImports resolves the imports the manifest declares into a frozen
// deps/ subtree and a generated import-map.json (E5.01), and builds the
// canonical bundle. The resolver applies the curated mirror allowlist and a
// per-import size cap; the bytes never leave the control plane at invoke
// time. The frozen bundle must still fit the bundle cap. See
// wiki/Creating-Functions-JavaScript.md and
// wiki/Operators-Capacity-and-Limits.md.
func (s *Service) freezeImports(ctx context.Context, m domain.Manifest, files map[string][]byte) (frozenBundle, error) {
	resolved, err := s.imports.Resolve(ctx, m, files)
	if err != nil {
		return frozenBundle{}, cserrors.Wrap(cserrors.CSValidationFailed, err.Error(), err)
	}
	raw, sha, size, err := bundle.BuildCanonical(resolved.Files)
	if err != nil {
		return frozenBundle{}, cserrors.Wrap(cserrors.CSValidationFailed, err.Error(), err)
	}
	if size > s.opts.MaxBundleBytes {
		return frozenBundle{}, cserrors.New(cserrors.CSBundleTooLarge, "bundle too large after freezing imports")
	}
	return frozenBundle{bytes: raw, sha: sha, size: size}, nil
}
