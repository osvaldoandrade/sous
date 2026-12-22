package domain

import (
	"fmt"
	"regexp"
	"strings"
)

// functionErrorCodePattern is what the code of a failure a function chose
// looks like: a letter, then letters, digits, "_", "." or "-", 64 in all.
var functionErrorCodePattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,63}$`)

// ReservedErrorCodePrefix starts the codes of the platform. A function
// cannot fail with one, so that no failure it chooses passes for one the
// platform detected.
const ReservedErrorCodePrefix = "CS_"

// ValidateFunctionErrorCode reports whether code may be the code of a
// failure a function chose (InvocationError.Code).
func ValidateFunctionErrorCode(code string) error {
	if !functionErrorCodePattern.MatchString(code) {
		return fmt.Errorf("the code of an error must be a letter followed by up to 63 letters, digits, '_', '.' or '-', not %q", code)
	}
	if strings.HasPrefix(strings.ToUpper(code), ReservedErrorCodePrefix) {
		return fmt.Errorf("the code %q starts with %s, which the codes of the platform use", code, ReservedErrorCodePrefix)
	}
	return nil
}
