package domain

import (
	"fmt"
	"regexp"
)

var (
	// A tenant id is the `tid` of the identity provider. The first form is
	// the one shared by Tikti and codeQ; the second is the form Sous used
	// on its own and is still accepted for existing data.
	tenantPattern         = regexp.MustCompile(`^(?:[a-z][a-z0-9-]{1,62}|t_[a-z0-9]{6,32})$`)
	namespacePattern      = regexp.MustCompile(`^[a-z][a-z0-9_-]{2,63}$`)
	functionPattern       = regexp.MustCompile(`^[a-z][a-z0-9_-]{2,63}$`)
	aliasPattern          = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,31}$`)
	entryPattern          = regexp.MustCompile(`^[a-zA-Z0-9._/-]+$`)
	runtimeVersionPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9._@:+-]{0,63}$`)
)

// ValidateTenant reports whether v is a tenant id: a lowercase name such as
// acme-dev, or t_ followed by lowercase letters and digits.
func ValidateTenant(v string) error {
	if !tenantPattern.MatchString(v) {
		return fmt.Errorf("invalid tenant")
	}
	return nil
}

// ValidateNamespace reports whether v is a namespace name: a lowercase letter
// followed by 2 to 63 lowercase letters, digits, '_' or '-'.
func ValidateNamespace(v string) error {
	if !namespacePattern.MatchString(v) {
		return fmt.Errorf("invalid namespace")
	}
	return nil
}

// ValidateFunction reports whether v is a function name, with the same rule
// as namespaces. Schedules, bindings and subscriptions use it too.
func ValidateFunction(v string) error {
	if !functionPattern.MatchString(v) {
		return fmt.Errorf("invalid function")
	}
	return nil
}

// ValidateAlias reports whether v is an alias: a lowercase letter followed by
// 1 to 31 lowercase letters, digits, '_' or '-'. A number is never an alias,
// since a reference of digits names a version.
func ValidateAlias(v string) error {
	if v == "" {
		return nil
	}
	if !aliasPattern.MatchString(v) {
		return fmt.Errorf("invalid alias")
	}
	return nil
}
