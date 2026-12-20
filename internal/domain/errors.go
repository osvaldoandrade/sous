package domain

import (
	"errors"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// ErrNotFound and ErrExists are the causes of the errors that say a record is
// missing or already there, wherever it is kept. Code tests for them with
// errors.Is.
var (
	ErrNotFound = errors.New("no such record")
	ErrExists   = errors.New("the record exists")
)

// NotFound is the error for a record that does not exist or has expired. A
// client receives it as 404 CS_NOT_FOUND.
func NotFound(what string) error {
	return cserrors.Wrap(cserrors.CSNotFound, what+" not found", ErrNotFound)
}

// Exists is the error for a record that cannot be created because another one
// holds its place. A client receives it as 409 CS_IDEMPOTENCY_CONFLICT.
func Exists(what string) error {
	return cserrors.Wrap(cserrors.CSIdempotencyConflict, what, ErrExists)
}
