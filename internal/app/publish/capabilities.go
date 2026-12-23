package publish

import (
	"encoding/json"
	"errors"
	"reflect"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// checkCapabilities refuses capabilities that a request names and that are
// not those of the manifest, in the shape of a configuration
// (domain.ManifestCapabilities.Config). The runtimes apply the capabilities
// of the manifest in the bundle, which the signature covers through the
// bundle's digest, and no others: a version whose configuration said
// otherwise would say what does not apply. A request that leaves them out
// gets the manifest's.
func checkCapabilities(asked map[string]any, m domain.Manifest) error {
	if asked == nil {
		return nil
	}
	same, err := sameJSON(asked, m.Capabilities.Config())
	if err == nil && same {
		return nil
	}
	const message = "must be the capabilities of the manifest, which the runtimes apply, or left out"
	refused := cserrors.New(cserrors.CSValidationFailed, "config.capabilities "+message)
	if err != nil {
		refused = cserrors.Wrap(cserrors.CSValidationFailed, "config.capabilities "+message, err)
	}
	return refused.WithDetails(cserrors.FieldError{Field: "config.capabilities", Message: message})
}

// sameJSON reports whether a and b are the same JSON, whatever the Go types of
// their numbers and lists: a configuration decoded from a request has float64
// numbers and []any lists where the manifest's has int and []string.
func sameJSON(a, b any) (bool, error) {
	var trees [2]any
	for i, v := range [2]any{a, b} {
		raw, err := json.Marshal(v)
		if err != nil {
			return false, err
		}
		if err := json.Unmarshal(raw, &trees[i]); err != nil {
			return false, errors.Join(errors.New("the capabilities are not JSON"), err)
		}
	}
	return reflect.DeepEqual(trees[0], trees[1]), nil
}
