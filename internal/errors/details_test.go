package errors

import "testing"

// An invalid field is a validation failure that names the field, and adding
// fields does not change the error it starts from.
func TestInvalidNamesTheFieldAtFault(t *testing.T) {
	err := Invalid("config.timeout_ms", "must be at most 900000")
	if err.Code != CSValidationFailed || err.Message != "config.timeout_ms: must be at most 900000" ||
		len(err.Details) != 1 || err.Details[0] != (FieldError{Field: "config.timeout_ms", Message: "must be at most 900000"}) {
		t.Fatalf("Invalid = %+v", err)
	}
	more := err.WithDetails(FieldError{Field: "alias", Message: "is too long"})
	if len(more.Details) != 2 || len(err.Details) != 1 || more.Code != err.Code {
		t.Fatalf("WithDetails = %+v, from %+v", more, err)
	}
}
