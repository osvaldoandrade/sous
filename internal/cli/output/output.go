// Package output prints what the commands of cs answer in the format the
// user chose with -o: text for people, a table, JSON or YAML. JSON and YAML
// print the values as the API has them, field for field; text and tables
// print the columns of a View.
package output

import (
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

// Format is an output format.
type Format string

// The output formats.
const (
	Text  Format = "text"
	JSON  Format = "json"
	YAML  Format = "yaml"
	Table Format = "table"
)

// Formats lists the output formats, the default first.
func Formats() []Format { return []Format{Text, JSON, YAML, Table} }

// Parse returns the format named s.
func Parse(s string) (Format, error) {
	f := Format(s)
	if slices.Contains(Formats(), f) {
		return f, nil
	}
	names := make([]string, 0, len(Formats()))
	for _, f := range Formats() {
		names = append(names, string(f))
	}
	return "", fmt.Errorf("unknown output format %q: use %s", s, strings.Join(names, ", "))
}

// Column is a column of a View: its name and how a value fills it.
type Column[T any] struct {
	Name  string
	Value func(T) string
}

// View says how values of type T read as text and in a table.
type View[T any] struct {
	// Columns are the fields shown: as the columns of a table, and as the
	// lines "name: value" of one value printed as text.
	Columns []Column[T]
	// Text, when set, prints one value as text instead of its columns.
	Text func(w io.Writer, v T) error
}

// Printer prints the results of a command.
type Printer struct {
	w      io.Writer
	format Format
}

// NewPrinter returns a printer of the format f to w.
func NewPrinter(w io.Writer, f Format) *Printer {
	return &Printer{w: w, format: f}
}

// Format is the format of the printer.
func (p *Printer) Format() Format { return p.format }

// Writer is where the printer prints.
func (p *Printer) Writer() io.Writer { return p.w }

// One prints one value.
func One[T any](p *Printer, v T, view View[T]) error {
	switch p.format {
	case JSON:
		return writeJSON(p.w, v, "  ")
	case YAML:
		return writeYAML(p.w, v)
	case Table:
		return writeTable(p.w, []T{v}, view.Columns)
	default:
		if view.Text != nil {
			return view.Text(p.w, v)
		}
		return writeFields(p.w, v, view.Columns)
	}
}

// Many prints a list: as an array in JSON and YAML, and as a table in text,
// where an empty list prints nothing.
func Many[T any](p *Printer, items []T, view View[T]) error {
	if items == nil {
		items = []T{}
	}
	switch p.format {
	case JSON:
		return writeJSON(p.w, items, "  ")
	case YAML:
		return writeYAML(p.w, items)
	case Table:
		return writeTable(p.w, items, view.Columns)
	default:
		if len(items) == 0 {
			return nil
		}
		return writeTable(p.w, items, view.Columns)
	}
}

// Stream prints values one at a time, as they come, for output whose end is
// not known in advance, such as a log that is followed: in JSON a value per
// line, in YAML a document per value, and in text and tables a line per
// value.
type Stream[T any] struct {
	p      *Printer
	view   View[T]
	header bool
}

// NewStream returns a stream of values of type T printed by p.
func NewStream[T any](p *Printer, view View[T]) *Stream[T] {
	return &Stream[T]{p: p, view: view}
}

// Write prints v.
func (s *Stream[T]) Write(v T) error {
	switch s.p.format {
	case JSON:
		return writeJSON(s.p.w, v, "")
	case YAML:
		if _, err := io.WriteString(s.p.w, "---\n"); err != nil {
			return err
		}
		return writeYAML(s.p.w, v)
	case Table:
		if !s.header {
			s.header = true
			if _, err := io.WriteString(s.p.w, strings.Join(headers(s.view.Columns), "\t")+"\n"); err != nil {
				return err
			}
		}
		_, err := io.WriteString(s.p.w, strings.Join(row(v, s.view.Columns), "\t")+"\n")
		return err
	default:
		if s.view.Text != nil {
			return s.view.Text(s.p.w, v)
		}
		_, err := io.WriteString(s.p.w, strings.Join(row(v, s.view.Columns), " ")+"\n")
		return err
	}
}

func writeJSON(w io.Writer, v any, indent string) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", indent)
	return enc.Encode(v)
}

func headers[T any](cols []Column[T]) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = strings.ToUpper(c.Name)
	}
	return out
}

// row is the cells of v: a line each, with "-" for an empty one, so that a
// table keeps one word per column.
func row[T any](v T, cols []Column[T]) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = cell(c.Value(v))
		if out[i] == "" {
			out[i] = "-"
		}
	}
	return out
}

// cell keeps a value on one line of a table.
func cell(s string) string {
	return strings.NewReplacer("\r", `\r`, "\n", `\n`, "\t", " ").Replace(s)
}

func writeTable[T any](w io.Writer, items []T, cols []Column[T]) error {
	tw := tabwriter.NewWriter(w, 0, 4, 3, ' ', 0)
	if _, err := fmt.Fprintln(tw, strings.Join(headers(cols), "\t")); err != nil {
		return err
	}
	for _, item := range items {
		if _, err := fmt.Fprintln(tw, strings.Join(row(item, cols), "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func writeFields[T any](w io.Writer, v T, cols []Column[T]) error {
	tw := tabwriter.NewWriter(w, 0, 4, 1, ' ', 0)
	for _, c := range cols {
		if _, err := fmt.Fprintf(tw, "%s:\t%s\n", c.Name, cell(c.Value(v))); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// Millis is a time in Unix milliseconds as text and tables show it: RFC 3339
// in UTC, or empty for 0.
func Millis(ms int64) string {
	if ms == 0 {
		return ""
	}
	return time.UnixMilli(ms).UTC().Format(time.RFC3339)
}

// Duration is a duration in milliseconds as text and tables show it.
func Duration(ms int64) string {
	return (time.Duration(ms) * time.Millisecond).String()
}
