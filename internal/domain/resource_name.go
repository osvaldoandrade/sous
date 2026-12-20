package domain

import (
	"fmt"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// ValidateResourceName checks the name of a schedule, worker binding or
// subscription; kind names which in the error. All follow the rule of
// function names (ValidateFunction): a lowercase letter, then 2 to 63
// lowercase letters, digits, '_' or '-'. Such a name is one segment of the
// paths that read and delete the resource, and reads the same however the
// path is encoded, so nothing is created that its DELETE cannot reach. A
// client receives the error as 400 CS_VALIDATION_NAME.
func ValidateResourceName(kind, name string) error {
	if err := ValidateFunction(name); err != nil {
		return cserrors.New(cserrors.CSValidationName, fmt.Sprintf(
			"invalid %s name %q: it must be a lowercase letter followed by 2 to 63 lowercase letters, digits, '_' or '-'", kind, name))
	}
	return nil
}
