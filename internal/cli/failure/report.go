package failure

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// hintFor is the next step after an error answer of the API.
func hintFor(e *Error) string {
	switch e.Code {
	case api.CodeAuthnMissingToken, api.CodeAuthnInvalidToken, api.CodeAuthnExpiredToken:
		return "log in again with cs auth login"
	case api.CodeAuthzDenied, api.CodeAuthzRoleMissing, api.CodeAuthzResourceMismatch:
		// The token may lack the action, or the operator may not give the
		// tenant what the action names, such as a Cadence domain.
		return "the token, or what the operator gives the tenant, does not allow this action, as the message says; cs auth whoami lists what the token grants"
	case api.CodeNotFound:
		return "check the name and the namespace (--namespace); the list commands show what exists"
	default:
		return hintForStatus(e)
	}
}

// hintForStatus is the next step after an error answer whose code has no
// next step of its own.
func hintForStatus(e *Error) string {
	switch {
	case e.Status == 429:
		if e.RetryAfter > 0 {
			return "repeat the command after " + e.RetryAfter.Round(time.Second).String()
		}
		return "repeat the command later"
	case e.Status >= 500 && e.RequestID != "":
		return "repeat the command; the log of the server has request " + e.RequestID
	case e.Status >= 500:
		return "repeat the command"
	}
	return ""
}

// Report is a failure as -o json prints it on standard error, in the shape
// of the error envelope of the API.
type Report struct {
	Error ReportBody `json:"error"`
}

// ReportBody is what a Report says.
type ReportBody struct {
	Message      string        `json:"message"`
	Code         api.ErrorCode `json:"code,omitempty"`
	Status       int           `json:"status,omitempty"`
	RequestID    string        `json:"request_id,omitempty"`
	ActivationID string        `json:"activation_id,omitempty"`
	Details      []Detail      `json:"details,omitempty"`
	Cause        string        `json:"cause,omitempty"`
	Hint         string        `json:"hint,omitempty"`
	ExitCode     int           `json:"exit_code"`
}

// Report returns the failure as -o json prints it.
func (e *Error) Report() Report {
	body := ReportBody{
		Message: e.Message, Code: e.Code, Status: e.Status, RequestID: e.RequestID,
		ActivationID: e.ActivationID, Details: e.Details, Hint: e.Hint, ExitCode: e.ExitCode(),
	}
	if e.Err != nil && e.Err.Error() != e.Message {
		body.Cause = e.Err.Error()
	}
	return Report{Error: body}
}

// Write prints err to w: as a Report in JSON when asJSON, otherwise as lines
// for people:
//
//	error: <what failed>
//	code: <CS_* code> (<status>), request <request id>
//	field <name>: <what is wrong with it>
//	cause: <why>
//	next step: <what to do>
//
// Only the first line is always there.
func Write(w io.Writer, err error, asJSON bool) error {
	e := Of(err)
	report := e.Report()
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		return enc.Encode(report)
	}
	body := report.Error
	var b strings.Builder
	fmt.Fprintf(&b, "error: %s\n", body.Message)
	if body.Code != "" || body.Status != 0 {
		line := "code: " + string(body.Code)
		switch {
		case body.Code == "":
			line = fmt.Sprintf("status: %d", body.Status)
		case body.Status != 0:
			line += fmt.Sprintf(" (%d)", body.Status)
		}
		if body.RequestID != "" {
			line += ", request " + body.RequestID
		}
		b.WriteString(line + "\n")
	}
	for _, d := range body.Details {
		fmt.Fprintf(&b, "field %s: %s\n", d.Field, d.Message)
	}
	if body.Cause != "" {
		fmt.Fprintf(&b, "cause: %s\n", body.Cause)
	}
	if body.Hint != "" {
		fmt.Fprintf(&b, "next step: %s\n", body.Hint)
	}
	_, werr := io.WriteString(w, b.String())
	return werr
}
