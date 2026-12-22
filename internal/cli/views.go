package cli

import (
	"encoding/base64"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cli/output"
)

// The views of the values cs prints: the columns of their tables, and the
// lines "name: value" of one of them as text.

type column[T any] = output.Column[T]

func list(items []string) string { return strings.Join(items, ",") }

// invokeResultView prints, as text, what the function answered: the status
// line, its headers and its body.
func invokeResultView() output.View[api.InvokeResult] {
	return output.View[api.InvokeResult]{
		Columns: []column[api.InvokeResult]{
			{Name: "activation", Value: func(r api.InvokeResult) string { return r.ActivationID }},
			{Name: "status", Value: func(r api.InvokeResult) string { return r.Status }},
			{Name: "duration", Value: func(r api.InvokeResult) string { return output.Duration(r.DurationMS) }},
			{Name: "status code", Value: func(r api.InvokeResult) string {
				if r.Result == nil {
					return ""
				}
				return strconv.Itoa(r.Result.StatusCode)
			}},
			{Name: "error", Value: func(r api.InvokeResult) string { return errorText(r.Error) }},
		},
		Text: func(w io.Writer, r api.InvokeResult) error {
			_, err := fmt.Fprintf(w, "activation %s: %s in %s\n", r.ActivationID, r.Status, output.Duration(r.DurationMS))
			if err == nil && r.Error != nil {
				_, err = fmt.Fprintf(w, "error: %s\n", errorText(r.Error))
			}
			if err == nil && r.Result != nil {
				err = writeResponse(w, r.Result)
			}
			return err
		},
	}
}

// writeResponse prints what a function answered: its status code, its
// headers sorted, a blank line and its body, decoded from base64.
func writeResponse(w io.Writer, res *api.FunctionResponse) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%d\n", res.StatusCode)
	names := make([]string, 0, len(res.Headers))
	for name := range res.Headers {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		fmt.Fprintf(&b, "%s: %s\n", name, res.Headers[name])
	}
	body := res.Body
	if res.IsBase64Encoded {
		if raw, err := base64.StdEncoding.DecodeString(body); err == nil {
			body = string(raw)
		}
	}
	if body != "" {
		b.WriteString("\n" + body)
		if !strings.HasSuffix(body, "\n") {
			b.WriteString("\n")
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func errorText(e *api.InvocationError) string {
	if e == nil {
		return ""
	}
	return strings.TrimPrefix(e.Type+": "+e.Message, ": ")
}
