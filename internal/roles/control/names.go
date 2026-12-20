package control

import (
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// validateName checks the name of a function, schedule, worker binding or
// subscription. All follow the rule of function names (api.ValidateFunction):
// a lowercase letter, then 2 to 63 lowercase letters, digits, '_' or '-'. Such
// a name is one segment of the paths that read and delete the resource, and
// reads the same however the path is encoded, so nothing is created that its
// DELETE cannot reach.
func validateName(kind, name string) error {
	if err := domain.ValidateFunction(name); err != nil {
		return cserrors.New(cserrors.CSValidationName, fmt.Sprintf(
			"invalid %s name %q: it must be a lowercase letter followed by 2 to 63 lowercase letters, digits, '_' or '-'", kind, name))
	}
	return nil
}

// refusal is the answer to a request that a validator refused: the error
// itself when it carries a code, CS_VALIDATION_FAILED otherwise.
func refusal(err error) error {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		return err
	}
	return cserrors.New(cserrors.CSValidationFailed, err.Error())
}
