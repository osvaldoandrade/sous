package cli

import (
	"errors"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
)

// explain turns the errors of the SDK into failures of cs, which say what to
// do about them. It is the one place where an error of the SDK becomes a
// failure with an exit status: an answer of the API by its code and its
// status, a refused API key as a refusal, and an argument the SDK did not
// send as wrong usage. Network failures stay as they are, and package
// failure tells them apart.
func explain(err error) error {
	var known *failure.Error
	if errors.As(err, &known) {
		return err
	}
	// A key that Tikti refused, for the first token of a call or for a new
	// one after a 401, is a refusal of the key: the SDK returns the error of
	// a renewal that failed, not the 401.
	if errors.Is(err, client.ErrAPIKeyRefused) {
		return &failure.Error{
			Kind:    failure.Refused,
			Message: "Tikti refused the API key",
			Hint:    "the key may be mistyped, expired or revoked, or belong to another Tikti; get a valid one and run cs auth login",
			Err:     err,
		}
	}
	if apiErr, ok := client.AsAPIError(err); ok {
		return failure.FromAnswer(answerOf(apiErr))
	}
	switch {
	case errors.Is(err, client.ErrNotSignable):
		return failure.Wrap(err, "the publish cannot be signed",
			"sign with a key file of cs signing-key rotate --out, and a manifest without imports, which the publish adds to the bundle; or publish it unsigned")
	case errors.Is(err, client.ErrNoTenant):
		return failure.Wrap(err, "no tenant", "log in with cs auth login, or set "+EnvTenant)
	case errors.Is(err, client.ErrInvalidArgument):
		return failure.Usage(strings.TrimPrefix(err.Error(), "sous: "), "")
	case errors.Is(err, client.ErrAnswerTooLarge):
		return &failure.Error{Kind: failure.Unavailable, Message: "the answer of the API is larger than cs reads", Err: err}
	}
	return err
}

// answerOf is what an error answer of the API says, as package failure
// reads it. The call sites of a workflow that cannot be replayed become
// details, so that they are printed.
func answerOf(e *client.APIError) failure.Answer {
	a := failure.Answer{
		Status: e.Status, Code: e.Code, Message: e.Message, RequestID: e.RequestID, RetryAfter: e.RetryAfter,
	}
	for _, d := range e.Details {
		a.Details = append(a.Details, failure.Detail{Field: d.Field, Message: d.Message})
	}
	for _, v := range e.Violations {
		a.Details = append(a.Details, failure.Detail{
			Field:   fmt.Sprintf("%s:%d:%d", v.File, v.Line, v.Column),
			Message: strings.TrimPrefix(v.Pattern+": "+v.Message, ": "),
		})
	}
	if a.Code == "" {
		a.Code = api.CodeInternal
	}
	return a
}
