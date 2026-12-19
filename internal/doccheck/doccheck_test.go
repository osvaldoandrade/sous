package doccheck

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// Every link of the repository's documentation leads somewhere: a file of
// the checkout, a page of the wiki, or a heading in one.
func TestTheDocumentationHasNoBrokenLinks(t *testing.T) {
	root, err := Root()
	if err != nil {
		t.Fatal(err)
	}
	docs, err := Documents(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) < 50 {
		t.Fatalf("found only %d documents under %s", len(docs), root)
	}
	if problems := BrokenLinks(root, docs); len(problems) > 0 {
		t.Fatalf("%d broken links:\n%s", len(problems), strings.Join(problems, "\n"))
	}
}

// The docs/ folder was replaced by the wiki. Nothing but the roadmap, which
// keeps the wording of its time, may send a reader there.
func TestNothingPointsAtTheOldDocsFolder(t *testing.T) {
	root, err := Root()
	if err != nil {
		t.Fatal(err)
	}
	texts := map[string]bool{".go": true, ".md": true, ".yaml": true, ".yml": true, ".json": true, ".html": true, ".sh": true, ".js": true, ".py": true, ".toml": true}
	var found []string
	err = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if path != root && (skipDir(d.Name()) || rel == "roadmap") {
				return filepath.SkipDir
			}
			return nil
		}
		if !texts[filepath.Ext(path)] && d.Name() != "Makefile" || rel == "internal/doccheck/doccheck_test.go" {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for i, l := range strings.Split(string(raw), "\n") {
			if OldDocs.MatchString(l) {
				found = append(found, rel+":"+itoa(i+1)+": "+strings.TrimSpace(l))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(found) > 0 {
		t.Fatalf("%d references to docs/, which is now the wiki:\n%s", len(found), strings.Join(found, "\n"))
	}
}

// Every error code, variable, metric and setting the documentation names
// exists in the code or the configuration. The roadmap and the migration
// guide may name what is gone.
func TestTheDocumentedIdentifiersExist(t *testing.T) {
	root, err := Root()
	if err != nil {
		t.Fatal(err)
	}
	docs, err := Documents(root)
	if err != nil {
		t.Fatal(err)
	}
	var current []Doc
	for _, d := range docs {
		if !strings.HasPrefix(d.Path, "roadmap/") {
			current = append(current, d)
		}
	}
	problems, err := UnknownIdentifiers(root, current, map[string]bool{"wiki/Operators-Migrations.md": true})
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) > 0 {
		t.Fatalf("%d names that no code has:\n%s", len(problems), strings.Join(problems, "\n"))
	}
}

func TestUnknownIdentifiers(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "codes.go"), []byte("const CS_STORAGE_UNAVAILABLE = 1 // cs_invoker_pool"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "codes_test.go"), []byte("CS_ONLY_IN_TESTS"), 0o644); err != nil {
		t.Fatal(err)
	}
	docs := []Doc{
		{Path: "a.md", Text: "CS_STORAGE_UNAVAILABLE and the CS_STORAGE_ family, cs_invoker_pool.\nCS_ONLY_IN_TESTS, CS_GONE_ and cs_made_up_total"},
		{Path: "old.md", Text: "CS_KVROCKS_ADDR"},
	}
	got, err := UnknownIdentifiers(root, docs, map[string]bool{"old.md": true})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a.md:2: CS_ONLY_IN_TESTS", "a.md:2: CS_GONE_", "a.md:2: cs_made_up_total"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestSlug(t *testing.T) {
	cases := map[string]string{
		"Install CLI":                        "install-cli",
		"`cs fn publish`":                    "cs-fn-publish",
		"What's new in v0.2?":                "whats-new-in-v02",
		"Step 1: [log in](Developers-CLI)":   "step-1-log-in",
		"Tikti — identity":                   "tikti--identity",
		"snake_case stays":                   "snake_case-stays",
		"<a id=\"x\"></a>Anchored heading":   "anchored-heading",
		"Fase 4: produto e comunicação (pt)": "fase-4-produto-e-comunicação-pt",
	}
	for in, want := range cases {
		if got := Slug(in); got != want {
			t.Errorf("Slug(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestAnchors(t *testing.T) {
	d := Doc{Path: "a.md", Text: "# Title\n## Usage\n```\n# not a heading\n```\n## Usage\n<a id=\"custom\"></a>\n"}
	got := Anchors(d)
	for _, want := range []string{"title", "usage", "usage-1", "custom"} {
		if !got[want] {
			t.Errorf("no anchor %q in %v", want, got)
		}
	}
	if got["not-a-heading"] {
		t.Error("a comment in a code block counted as a heading")
	}
}

func TestLinks(t *testing.T) {
	d := Doc{Path: "README.md", Text: strings.Join([]string{
		"See [the CLI](wiki/Developers-CLI.md#usage) and ![logo](img/logo.png \"Logo\").",
		"`[not a link](nowhere)`",
		"```",
		"[not a link either](nowhere)",
		"```",
		"[ref]: https://example.com/x",
		`<a href="SECURITY.md">policy</a>`,
		"[nested [brackets]](CONTRIBUTING.md)",
	}, "\n")}
	var got []string
	for _, l := range Links(d) {
		got = append(got, l.Target)
	}
	want := []string{"wiki/Developers-CLI.md#usage", "img/logo.png", "https://example.com/x", "SECURITY.md", "CONTRIBUTING.md"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("links %q, want %q", got, want)
	}
}

func TestBrokenLinks(t *testing.T) {
	root := t.TempDir()
	write := func(p, text string) Doc {
		full := filepath.Join(root, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		return Doc{Path: p, Text: text}
	}
	page := write("wiki/Page.md", "# Page\n## Flags\n")
	readme := write("README.md", strings.Join([]string{
		"[ok](wiki/Page.md#flags)",
		"[ok](" + RepositoryURL + "/wiki/Page#page)",
		"[ok](" + RepositoryURL + "/blob/main/README.md)",
		"[ok](" + RepositoryURL + "/blob/a2c4bd46b3cf3f7e2fa49458ca35b5a2a40df476/docs/02-requirements.md)",
		"[ok](" + RepositoryURL + "/tree/main/wiki)",
		"[ok](https://raw.githubusercontent.com/osvaldoandrade/sous/main/README.md)",
		"[ok](https://example.com/anything)",
		"[ok](mailto:someone@example.com)",
		"[bad](wiki/Page.md#nope)",
		"[bad](docs/15-security.md)",
		"[bad](" + RepositoryURL + "/wiki/Gone)",
		"[bad](" + RepositoryURL + "/blob/main/gone.go)",
		"[bad](#missing)",
		"[bad](../outside.md)",
	}, "\n"))
	wiki := write("wiki/Home.md", "[ok](Page)\n[ok](Page#flags)\n[bad](Missing-Page)\n[ok](../README.md)\n[ok](Page.md#flags)\n")
	got := BrokenLinks(root, []Doc{page, readme, wiki})
	want := []string{
		"README.md:9: wiki/Page.md#nope: no heading or id nope in wiki/Page.md",
		"README.md:10: docs/15-security.md: no such file: docs/15-security.md",
		"README.md:11: " + RepositoryURL + "/wiki/Gone: no such file: wiki/Gone.md",
		"README.md:12: " + RepositoryURL + "/blob/main/gone.go: no such file: gone.go",
		"README.md:13: #missing: no heading or id missing in README.md",
		"README.md:14: ../outside.md: leads out of the repository",
		"wiki/Home.md:3: Missing-Page: no such file: wiki/Missing-Page.md",
		"wiki/Home.md:4: ../README.md: leads out of the wiki; link to " + RepositoryURL + "/blob/main/README.md",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// The forms of links and headings that the review found the checker read
// wrong.
func TestLinkAndHeadingForms(t *testing.T) {
	root := t.TempDir()
	write := func(p, text string) Doc {
		full := filepath.Join(root, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		return Doc{Path: p, Text: text}
	}
	target := write("t.md", strings.Join([]string{
		"Setext Heading",
		"==============",
		"",
		"## _Emph_ heading",
		"## Q&amp;A",
		`<div data-name="fake"></div>`,
	}, "\n"))
	doc := write("d.md", strings.Join([]string{
		"[ok](t.md#setext-heading) [ok](t.md#emph-heading) [ok](t.md#qa)",
		"[bad](t.md#fake)",
		"[bad](gone1.md 'title') [bad](gone2.md (title)) [bad](<gone 3.md>)",
		"[![badge](gone4.png)](t.md)",
		"[bad](..)",
		"[^1]: A footnote, not a link.",
		"[bad][nowhere] and [ok][defined]",
		"",
		"[defined]: t.md",
	}, "\n"))
	got := BrokenLinks(root, []Doc{target, doc})
	want := []string{
		"d.md:7: nowhere: no definition [nowhere]: ...",
		"d.md:2: t.md#fake: no heading or id fake in t.md",
		"d.md:3: gone1.md: no such file: gone1.md",
		"d.md:3: gone2.md: no such file: gone2.md",
		"d.md:3: gone 3.md: no such file: gone 3.md",
		"d.md:4: gone4.png: no such file: gone4.png",
		"d.md:5: ..: leads out of the repository",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Copies of the repository in hidden folders, such as worktrees of tools,
// are not its documentation.
func TestDocumentsLeaveOutHiddenFolders(t *testing.T) {
	root := t.TempDir()
	for _, p := range []string{"README.md", ".github/pull_request_template.md", ".claude/worktrees/w/wiki/Home.md", ".stack/src/x/README.md"} {
		full := filepath.Join(root, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	docs, err := Documents(root)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, d := range docs {
		got = append(got, d.Path)
	}
	if !reflect.DeepEqual(got, []string{".github/pull_request_template.md", "README.md"}) {
		t.Fatalf("documents: %q", got)
	}
}

func TestCommands(t *testing.T) {
	d := Doc{Path: "x.md", Text: strings.Join([]string{
		"Run `cs fn publish hello --draft d1` and not `csv` or `cs-js`.",
		"```bash",
		"$ cs auth login --credential-file key   # log in",
		"CS_CREDENTIAL=k ./bin/cs auth whoami && cs fn invoke \\",
		"  hello@prod --event e.json",
		"echo '{}' | cs fn test --path . ; make build",
		"# cs fn nope",
		"```",
		"```json",
		`{"cmd": "cs fn nope"}`,
		"```",
		"```js",
		"cs fn nope",
		"```",
		"Inline code is a command only when it starts with cs: `make && cs fn nope`.",
		"```bash title=\"run\"",
		`curl -H "Authorization: Bearer $(cs auth token)" -d '{}' http://x`,
		"```",
	}, "\n")}
	var got []string
	for _, c := range Commands(d) {
		got = append(got, strings.Join(c.Args, " "))
	}
	want := []string{
		"fn publish hello --draft d1",
		"auth login --credential-file key",
		"auth whoami",
		"fn invoke hello@prod --event e.json",
		"fn test --path .",
		"auth token",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q\nwant %q", got, want)
	}

	page := Doc{Path: "index.html", Text: "<p>x</p>\n<pre><code><span>$</span> cs fn init hello\n<b>cs</b> fn test --path hello</code></pre>"}
	got = nil
	for _, c := range Commands(page) {
		got = append(got, strings.Join(c.Args, " "))
	}
	if !reflect.DeepEqual(got, []string{"fn init hello", "fn test --path hello"}) {
		t.Fatalf("page commands %q", got)
	}
}
