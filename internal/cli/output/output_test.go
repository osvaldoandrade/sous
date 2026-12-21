package output

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type fn struct {
	Name      string            `json:"name"`
	Runtime   string            `json:"runtime"`
	Version   int64             `json:"version"`
	Labels    map[string]string `json:"labels,omitempty"`
	Note      string            `json:"note"`
	CreatedMS int64             `json:"created_at_ms"`
}

var fnView = View[fn]{Columns: []Column[fn]{
	{"name", func(f fn) string { return f.Name }},
	{"runtime", func(f fn) string { return f.Runtime }},
	{"note", func(f fn) string { return f.Note }},
}}

func render(t *testing.T, f Format, do func(p *Printer) error) string {
	t.Helper()
	var b bytes.Buffer
	if err := do(NewPrinter(&b, f)); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func TestParse(t *testing.T) {
	for _, f := range Formats() {
		if got, err := Parse(string(f)); err != nil || got != f {
			t.Errorf("Parse(%q) = %q, %v", f, got, err)
		}
	}
	for _, bad := range []string{"", "JSON", "xml", "pretty"} {
		if _, err := Parse(bad); err == nil || !strings.Contains(err.Error(), "use text, json, yaml, table") {
			t.Errorf("Parse(%q): %v", bad, err)
		}
	}
	if Formats()[0] != Text {
		t.Error("text is not the default")
	}
}

func TestOne(t *testing.T) {
	v := fn{Name: "hello", Runtime: "cs-js", Version: 3, Note: "two\nlines", CreatedMS: 1}
	tests := []struct {
		format Format
		want   string
	}{
		{Text, "name:    hello\nruntime: cs-js\nnote:    two\\nlines\n"},
		{Table, "NAME    RUNTIME   NOTE\nhello   cs-js     two\\nlines\n"},
		{JSON, "{\n  \"name\": \"hello\",\n  \"runtime\": \"cs-js\",\n  \"version\": 3,\n  \"note\": \"two\\nlines\",\n  \"created_at_ms\": 1\n}\n"},
		{YAML, "name: hello\nruntime: cs-js\nversion: 3\nnote: |-\n  two\n  lines\ncreated_at_ms: 1\n"},
	}
	for _, tt := range tests {
		t.Run(string(tt.format), func(t *testing.T) {
			if got := render(t, tt.format, func(p *Printer) error { return One(p, v, fnView) }); got != tt.want {
				t.Fatalf("got\n%q\nwant\n%q", got, tt.want)
			}
		})
	}
}

func TestOneWithATextOfItsOwn(t *testing.T) {
	view := fnView
	view.Text = func(w io.Writer, f fn) error {
		_, err := fmt.Fprintf(w, "%s runs on %s\n", f.Name, f.Runtime)
		return err
	}
	v := fn{Name: "hello", Runtime: "cs-js"}
	if got := render(t, Text, func(p *Printer) error { return One(p, v, view) }); got != "hello runs on cs-js\n" {
		t.Fatalf("text: %q", got)
	}
	if got := render(t, Table, func(p *Printer) error { return One(p, v, view) }); !strings.HasPrefix(got, "NAME") {
		t.Fatalf("a table does not use the text: %q", got)
	}
}

func TestMany(t *testing.T) {
	items := []fn{{Name: "a", Runtime: "cs-js"}, {Name: "bb", Runtime: "cs-python", Note: "x\ty"}}
	tests := []struct {
		format Format
		items  []fn
		want   string
	}{
		{Text, items, "NAME   RUNTIME     NOTE\na      cs-js       -\nbb     cs-python   x y\n"},
		{Table, items, "NAME   RUNTIME     NOTE\na      cs-js       -\nbb     cs-python   x y\n"},
		{Text, nil, ""},
		{Table, nil, "NAME   RUNTIME   NOTE\n"},
		{JSON, nil, "[]\n"},
		{YAML, nil, "[]\n"},
		{YAML, items[:1], "- name: a\n  runtime: cs-js\n  version: 0\n  note: \"\"\n  created_at_ms: 0\n"},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s %d", tt.format, len(tt.items)), func(t *testing.T) {
			if got := render(t, tt.format, func(p *Printer) error { return Many(p, tt.items, fnView) }); got != tt.want {
				t.Fatalf("got\n%q\nwant\n%q", got, tt.want)
			}
		})
	}
	got := render(t, JSON, func(p *Printer) error { return Many(p, items, fnView) })
	var back []fn
	if err := json.Unmarshal([]byte(got), &back); err != nil || len(back) != 2 || back[1].Note != "x\ty" {
		t.Fatalf("JSON keeps the values as they are: %v %+v", err, back)
	}
}

// YAML has the field names of JSON, and values that YAML would read as
// another type stay strings.
func TestYAMLReadsBackAsTheJSON(t *testing.T) {
	v := map[string]any{"enabled": "true", "count": "10", "empty": "", "null": nil, "n": 1.5, "list": []string{"on", "no"}, "nested": map[string]any{"a": "~"}}
	out := render(t, YAML, func(p *Printer) error { return One(p, v, View[map[string]any]{}) })
	var back map[string]any
	if err := yaml.Unmarshal([]byte(out), &back); err != nil {
		t.Fatal(err)
	}
	want, _ := json.Marshal(v)
	got, _ := json.Marshal(back)
	if string(got) != string(want) {
		t.Fatalf("YAML\n%s\nreads back as %s, want %s", out, got, want)
	}
}

func TestStream(t *testing.T) {
	items := []fn{{Name: "a", Runtime: "cs-js"}, {Name: "b", Runtime: "cs-wasm"}}
	lineView := fnView
	lineView.Text = func(w io.Writer, f fn) error {
		_, err := fmt.Fprintln(w, f.Name)
		return err
	}
	tests := []struct {
		format Format
		view   View[fn]
		want   string
	}{
		{JSON, fnView, `{"name":"a","runtime":"cs-js","version":0,"note":"","created_at_ms":0}` + "\n" + `{"name":"b","runtime":"cs-wasm","version":0,"note":"","created_at_ms":0}` + "\n"},
		{YAML, fnView, "---\nname: a\nruntime: cs-js\nversion: 0\nnote: \"\"\ncreated_at_ms: 0\n---\nname: b\nruntime: cs-wasm\nversion: 0\nnote: \"\"\ncreated_at_ms: 0\n"},
		{Table, fnView, "NAME\tRUNTIME\tNOTE\na\tcs-js\t-\nb\tcs-wasm\t-\n"},
		{Text, fnView, "a cs-js -\nb cs-wasm -\n"},
		{Text, lineView, "a\nb\n"},
	}
	for _, tt := range tests {
		t.Run(string(tt.format), func(t *testing.T) {
			got := render(t, tt.format, func(p *Printer) error {
				s := NewStream(p, tt.view)
				for _, it := range items {
					if err := s.Write(it); err != nil {
						return err
					}
				}
				return nil
			})
			if got != tt.want {
				t.Fatalf("got\n%q\nwant\n%q", got, tt.want)
			}
		})
	}
}

func TestMillisAndDuration(t *testing.T) {
	if got := Millis(0); got != "" {
		t.Errorf("Millis(0) = %q", got)
	}
	if got := Millis(1797559819000); got != "2026-12-18T02:10:19Z" {
		t.Errorf("Millis = %q", got)
	}
	if got := Duration(1500); got != "1.5s" {
		t.Errorf("Duration = %q", got)
	}
}
