// Package doccheck reads the documentation of the repository so that tests
// can hold it to the code: every link must lead somewhere, and every `cs`
// command it shows must exist (see cmd/cs-cli/docs_test.go).
package doccheck

import (
	"errors"
	"html"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode"
)

// Doc is one document of the repository.
type Doc struct {
	// Path is relative to the root of the repository, with forward slashes.
	Path string
	Text string
}

// Root finds the root of the repository from the working directory.
func Root() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("no go.mod above the working directory")
		}
		dir = parent
	}
}

// skipped are directories that hold no documentation of the project.
var skipped = map[string]bool{"bin": true, "dist": true, "node_modules": true, "vendor": true}

// skipDir reports whether a walk leaves out a directory: build output, and
// hidden ones such as .git, .stack (the local stack) and the worktrees of
// tools, which hold copies of the repository. .github is the project's.
func skipDir(name string) bool {
	return skipped[name] || strings.HasPrefix(name, ".") && name != ".github"
}

// Documents returns every Markdown file of the repository and the site's
// index.html.
func Documents(root string) ([]Doc, error) {
	var docs []Doc
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && skipDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if !strings.HasSuffix(rel, ".md") && rel != "index.html" {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		docs = append(docs, Doc{Path: rel, Text: string(raw)})
		return nil
	})
	return docs, err
}

// IsHTML reports whether the document is a page rather than Markdown.
func (d Doc) IsHTML() bool { return strings.HasSuffix(d.Path, ".html") }

// IsWikiPage reports whether the document is a page of the wiki, whose links
// name other pages without an extension.
func (d Doc) IsWikiPage() bool { return strings.HasPrefix(d.Path, "wiki/") }

// line is one line of Markdown with what kind of text it is.
type line struct {
	number int
	text   string
	// fence is the info string of the code block the line is in, or ""
	// for a line of prose. A line that opens or closes a block is neither.
	inCode bool
	fence  string
}

func lines(text string) []line {
	var out []line
	inCode := false
	fence := ""
	for i, l := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(l)
		if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			if inCode {
				inCode, fence = false, ""
			} else {
				inCode = true
				// The language is the first word of the info string, as in
				// ```bash title="x".
				info := strings.Fields(strings.ToLower(strings.Trim(trimmed, "`~")))
				fence = ""
				if len(info) > 0 {
					fence = info[0]
				}
			}
			continue
		}
		out = append(out, line{number: i + 1, text: l, inCode: inCode, fence: fence})
	}
	return out
}

var inlineCode = regexp.MustCompile("`+[^`]*`+")

// Link is a link found in a document.
type Link struct {
	Line   int
	Target string
}

var (
	mdLink = regexp.MustCompile(`!?\[(?:[^\[\]]|\[[^\[\]]*\])*\]\(\s*(?:<([^<>]*)>|([^()\s<>]+(?:\([^()\s]*\))?[^()\s<>]*))(?:\s+(?:"[^"]*"|'[^']*'|\([^()]*\)))?\s*\)`)
	// An image can be the text of a link: [![badge](img.svg)](page.md).
	imageInLink = regexp.MustCompile(`\[!\[[^\[\]]*\]\(\s*<?([^()\s<>]+)>?[^()]*\)`)
	refLink     = regexp.MustCompile(`^\s{0,3}\[([^\]]+)\]:\s*<?(\S+?)>?(?:\s+.*)?$`)
	refUse      = regexp.MustCompile(`\[([^\[\]]+)\]\[([^\[\]]*)\]`)
	htmlLink    = regexp.MustCompile(`(?i)\b(?:href|src)\s*=\s*"([^"]*)"`)
	htmlLink1   = regexp.MustCompile(`(?i)\b(?:href|src)\s*=\s*'([^']*)'`)
)

// Links returns the links of a document, leaving out what is inside code.
func Links(d Doc) []Link {
	var out []Link
	if d.IsHTML() {
		for i, l := range strings.Split(d.Text, "\n") {
			for _, re := range []*regexp.Regexp{htmlLink, htmlLink1} {
				for _, m := range re.FindAllStringSubmatch(l, -1) {
					out = append(out, Link{Line: i + 1, Target: html.UnescapeString(m[1])})
				}
			}
		}
		return out
	}
	for _, l := range lines(d.Text) {
		if l.inCode {
			continue
		}
		text := inlineCode.ReplaceAllString(l.text, "")
		for _, m := range mdLink.FindAllStringSubmatch(text, -1) {
			out = append(out, Link{Line: l.number, Target: m[1] + m[2]})
		}
		for _, m := range imageInLink.FindAllStringSubmatch(text, -1) {
			out = append(out, Link{Line: l.number, Target: m[1]})
		}
		// A footnote, [^1]: text, is not a link.
		if m := refLink.FindStringSubmatch(text); m != nil && !strings.HasPrefix(m[1], "^") {
			out = append(out, Link{Line: l.number, Target: m[2]})
		}
		for _, re := range []*regexp.Regexp{htmlLink, htmlLink1} {
			for _, m := range re.FindAllStringSubmatch(text, -1) {
				out = append(out, Link{Line: l.number, Target: html.UnescapeString(m[1])})
			}
		}
	}
	return out
}

// UndefinedReferences returns the reference links of a Markdown document,
// [text][label] or [label][], whose label the document does not define.
func UndefinedReferences(d Doc) []Link {
	if d.IsHTML() {
		return nil
	}
	defined := map[string]bool{}
	all := lines(d.Text)
	for _, l := range all {
		if m := refLink.FindStringSubmatch(l.text); m != nil && !l.inCode {
			defined[strings.ToLower(m[1])] = true
		}
	}
	var out []Link
	for _, l := range all {
		if l.inCode {
			continue
		}
		for _, m := range refUse.FindAllStringSubmatch(inlineCode.ReplaceAllString(l.text, ""), -1) {
			label := m[2]
			if label == "" {
				label = m[1]
			}
			if !defined[strings.ToLower(label)] {
				out = append(out, Link{Line: l.number, Target: label})
			}
		}
	}
	return out
}

var (
	heading   = regexp.MustCompile(`^\s{0,3}#{1,6}\s+(.*?)\s*#*\s*$`)
	setext    = regexp.MustCompile(`^\s{0,3}(=+|-+)\s*$`)
	htmlID    = regexp.MustCompile(`(?i)(?:^|\s)(?:id|name)\s*=\s*"([^"]+)"`)
	linkInMD  = regexp.MustCompile(`\[([^\]]*)\]\([^)]*\)`)
	htmlTagRe = regexp.MustCompile(`<[^>]+>`)
	// Emphasis with underscores, as in _word_ or __word__, is not text.
	underscoreEmphasis = regexp.MustCompile(`(^|[\s(])_+|_+($|[\s).,:;!?])`)
)

// Anchors returns the fragments a link can name in the document: the slugs
// GitHub gives its headings, and the ids of its HTML elements.
func Anchors(d Doc) map[string]bool {
	out := map[string]bool{}
	if d.IsHTML() {
		for _, m := range htmlID.FindAllStringSubmatch(d.Text, -1) {
			out[m[1]] = true
		}
		return out
	}
	seen := map[string]int{}
	all := lines(d.Text)
	for i, l := range all {
		if l.inCode {
			continue
		}
		for _, m := range htmlID.FindAllStringSubmatch(inlineCode.ReplaceAllString(l.text, ""), -1) {
			out[m[1]] = true
		}
		title := ""
		if m := heading.FindStringSubmatch(l.text); m != nil {
			title = m[1]
		} else if i+1 < len(all) && !all[i+1].inCode && all[i+1].number == l.number+1 && setext.MatchString(all[i+1].text) &&
			strings.TrimSpace(l.text) != "" && !strings.HasPrefix(strings.TrimSpace(l.text), "|") &&
			!strings.HasPrefix(strings.TrimSpace(l.text), "- ") && !strings.HasPrefix(strings.TrimSpace(l.text), "* ") &&
			(i == 0 || strings.TrimSpace(all[i-1].text) == "") {
			// Text underlined with === or --- is a heading too.
			title = strings.TrimSpace(l.text)
		}
		if title == "" {
			continue
		}
		slug := Slug(title)
		if n := seen[slug]; n > 0 {
			out[slug+"-"+itoa(n)] = true
		} else {
			out[slug] = true
		}
		seen[slug]++
	}
	return out
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

// Slug is the fragment GitHub gives a heading: its text in lower case,
// without punctuation, with a hyphen for each space.
func Slug(text string) string {
	text = linkInMD.ReplaceAllString(text, "$1")
	text = htmlTagRe.ReplaceAllString(text, "")
	text = html.UnescapeString(text)
	text = underscoreEmphasis.ReplaceAllString(text, "$1$2")
	text = strings.ToLower(text)
	var b strings.Builder
	for _, r := range text {
		switch {
		case r == ' ':
			b.WriteRune('-')
		case r == '-' || r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r):
			b.WriteRune(r)
		}
	}
	return b.String()
}

// Command is a `cs` command shown in a document.
type Command struct {
	Line int
	// Args are the words after `cs`.
	Args []string
}

// shellLanguages are the code blocks whose lines are commands to run.
var shellLanguages = map[string]bool{"": true, "bash": true, "sh": true, "shell": true, "console": true, "zsh": true, "text": true, "powershell": true}

// Commands returns the `cs` commands a document shows: in shell code blocks,
// in inline code that starts with "cs ", and in the code of a page.
func Commands(d Doc) []Command {
	var out []Command
	if d.IsHTML() {
		for _, block := range htmlCode(d.Text) {
			out = append(out, shellCommands(block.text, block.line)...)
		}
		return out
	}
	var pending strings.Builder
	pendingLine := 0
	for _, l := range lines(d.Text) {
		if l.inCode {
			if !shellLanguages[l.fence] {
				continue
			}
			// A backslash at the end joins the next line.
			text := strings.TrimRight(l.text, " \t")
			if pending.Len() == 0 {
				pendingLine = l.number
			}
			if strings.HasSuffix(text, "\\") {
				pending.WriteString(strings.TrimSuffix(text, "\\") + " ")
				continue
			}
			pending.WriteString(text)
			out = append(out, shellCommands(pending.String(), pendingLine)...)
			pending.Reset()
			continue
		}
		for _, span := range inlineCode.FindAllString(l.text, -1) {
			code := strings.Trim(span, "`")
			if strings.HasPrefix(code, "cs ") || code == "cs" {
				out = append(out, shellCommands(code, l.number)...)
			}
		}
	}
	return out
}

type codeBlock struct {
	line int
	text string
}

var htmlCodeRe = regexp.MustCompile(`(?is)<(pre|code)\b[^>]*>(.*?)</(?:pre|code)>`)

// htmlCode returns the text of the <pre> and <code> elements of a page.
func htmlCode(page string) []codeBlock {
	var out []codeBlock
	for _, m := range htmlCodeRe.FindAllStringSubmatchIndex(page, -1) {
		inner := page[m[4]:m[5]]
		start := strings.Count(page[:m[4]], "\n") + 1
		inner = htmlTagRe.ReplaceAllString(inner, "")
		inner = html.UnescapeString(inner)
		for i, l := range strings.Split(inner, "\n") {
			out = append(out, codeBlock{line: start + i, text: l})
		}
	}
	return out
}

// shellCommands finds the `cs` commands in one line of shell.
func shellCommands(text string, lineNumber int) []Command {
	text = strings.TrimSpace(text)
	for _, prompt := range []string{"$ ", "% ", "> ", "PS> "} {
		text = strings.TrimPrefix(text, prompt)
	}
	if strings.HasPrefix(text, "#") {
		return nil
	}
	var out []Command
	// A command substitution, even inside quotes, is a command of its own:
	// curl -H "Authorization: Bearer $(cs auth token)".
	for _, m := range substitution.FindAllStringSubmatch(text, -1) {
		out = append(out, shellCommands(m[1], lineNumber)...)
	}
	text = substitution.ReplaceAllString(text, "x")
	for _, segment := range splitSegments(text) {
		words := splitWords(segment)
		// Leading assignments and wrappers are not the command.
		for len(words) > 0 && (strings.Contains(words[0], "=") && !strings.HasPrefix(words[0], "-") ||
			words[0] == "sudo" || words[0] == "env" || words[0] == "time" || words[0] == "exec") {
			words = words[1:]
		}
		if len(words) == 0 {
			continue
		}
		name := words[0]
		if name == "cs" || strings.HasSuffix(name, "/cs") || name == "cs.exe" {
			out = append(out, Command{Line: lineNumber, Args: words[1:]})
		}
	}
	return out
}

var substitution = regexp.MustCompile(`\$\(([^()]*)\)`)

// splitSegments cuts a line of shell at ;, &&, || and |, outside quotes, and
// drops a trailing comment.
func splitSegments(text string) []string {
	var out []string
	var cur strings.Builder
	var quote rune
	runes := []rune(text)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			}
			cur.WriteRune(r)
		case r == '\'' || r == '"':
			quote = r
			cur.WriteRune(r)
		case r == '#' && (i == 0 || runes[i-1] == ' ' || runes[i-1] == '\t'):
			i = len(runes)
		case r == ';' || r == '|' || r == '&' && i+1 < len(runes) && runes[i+1] == '&' || r == '(' || r == ')' || r == '`':
			out = append(out, cur.String())
			cur.Reset()
			if i+1 < len(runes) && (runes[i+1] == '&' || runes[i+1] == '|') {
				i++
			}
		default:
			cur.WriteRune(r)
		}
	}
	return append(out, cur.String())
}

// splitWords splits a command into words, keeping quoted text whole.
func splitWords(text string) []string {
	var out []string
	var cur strings.Builder
	var quote rune
	inWord := false
	for _, r := range text {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote, inWord = r, true
		case r == ' ' || r == '\t':
			if inWord {
				out = append(out, cur.String())
				cur.Reset()
				inWord = false
			}
		default:
			cur.WriteRune(r)
			inWord = true
		}
	}
	if inWord {
		out = append(out, cur.String())
	}
	return out
}

// RepositoryURL is where the repository and its wiki live. A link there is
// checked against the files of this checkout.
const RepositoryURL = "https://github.com/osvaldoandrade/sous"

const rawURL = "https://raw.githubusercontent.com/osvaldoandrade/sous/"

var commitID = regexp.MustCompile(`^[0-9a-f]{40}$`)

// OldDocs matches a reference to the docs/ folder the wiki replaced.
var OldDocs = regexp.MustCompile(`docs/[0-9]{2}[a-z]?-[a-z0-9-]+\.md`)

// BrokenLinks returns a line for each link of docs that leads nowhere: a
// file or wiki page that does not exist, or a fragment that names no heading.
// Links to other sites are not followed.
func BrokenLinks(root string, docs []Doc) []string {
	byPath := map[string]Doc{}
	for _, d := range docs {
		byPath[d.Path] = d
	}
	anchors := map[string]map[string]bool{}
	anchorsOf := func(p string) (map[string]bool, bool) {
		if a, ok := anchors[p]; ok {
			return a, true
		}
		d, ok := byPath[p]
		if !ok {
			raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(p)))
			if err != nil {
				return nil, false
			}
			d = Doc{Path: p, Text: string(raw)}
		}
		anchors[p] = Anchors(d)
		return anchors[p], true
	}
	var problems []string
	report := func(d Doc, l Link, why string) {
		problems = append(problems, d.Path+":"+itoa(l.Line)+": "+l.Target+": "+why)
	}
	for _, d := range docs {
		for _, l := range UndefinedReferences(d) {
			report(d, l, "no definition ["+l.Target+"]: ...")
		}
		for _, l := range Links(d) {
			file, fragment, why := resolve(root, d, l.Target)
			if why != "" {
				report(d, l, why)
				continue
			}
			if file == "" || fragment == "" || !(strings.HasSuffix(file, ".md") || strings.HasSuffix(file, ".html")) {
				continue
			}
			a, ok := anchorsOf(file)
			if ok && !a[fragment] {
				report(d, l, "no heading or id "+fragment+" in "+file)
			}
		}
	}
	return problems
}

// resolve finds the file of the repository a link leads to. It returns no
// file for a link to another site, and a reason when the link is broken.
func resolve(root string, d Doc, target string) (file, fragment, why string) {
	target = strings.TrimSpace(target)
	if target == "" {
		return "", "", "empty link"
	}
	for _, scheme := range []string{"mailto:", "tel:", "javascript:", "data:", "about:"} {
		if strings.HasPrefix(target, scheme) {
			return "", "", ""
		}
	}
	if i := strings.Index(target, "#"); i >= 0 {
		target, fragment = target[:i], target[i+1:]
	}
	if i := strings.Index(target, "?"); i >= 0 {
		target = target[:i]
	}
	if unescaped, err := urlUnescape(target); err == nil {
		target = unescaped
	}
	var p string
	switch {
	case target == "":
		p = d.Path
	case strings.HasPrefix(target, RepositoryURL+"/wiki"):
		page := strings.Trim(strings.TrimPrefix(target, RepositoryURL+"/wiki"), "/")
		if page == "" {
			page = "Home"
		}
		p = "wiki/" + page + ".md"
	case strings.HasPrefix(target, RepositoryURL+"/blob/") || strings.HasPrefix(target, RepositoryURL+"/tree/"):
		rest := strings.SplitN(strings.TrimPrefix(strings.TrimPrefix(target, RepositoryURL+"/"), "blob/"), "/", 2)
		if strings.HasPrefix(target, RepositoryURL+"/tree/") {
			rest = strings.SplitN(strings.TrimPrefix(target, RepositoryURL+"/tree/"), "/", 2)
		}
		if len(rest) < 2 || commitID.MatchString(rest[0]) {
			// A link pinned to a commit shows the repository as it was,
			// which a checkout of today cannot confirm.
			return "", "", ""
		}
		p = strings.TrimSuffix(rest[1], "/")
	case strings.HasPrefix(target, rawURL):
		rest := strings.SplitN(strings.TrimPrefix(target, rawURL), "/", 2)
		if len(rest) < 2 {
			return "", "", "no file in the link"
		}
		p = rest[1]
	case strings.Contains(target, "://") || strings.HasPrefix(target, "//"):
		return "", "", ""
	case d.IsWikiPage() && !strings.Contains(target, "/") && filepath.Ext(target) == "":
		p = "wiki/" + target + ".md"
	case strings.HasPrefix(target, "/"):
		p = strings.TrimPrefix(target, "/")
	default:
		p = filepath.ToSlash(filepath.Join(filepath.Dir(d.Path), target))
	}
	p = filepath.ToSlash(filepath.Clean(p))
	if p == ".." || strings.HasPrefix(p, "../") {
		return "", "", "leads out of the repository"
	}
	// The wiki is published on its own: a page can only reach other pages,
	// and the repository through its GitHub address.
	if d.IsWikiPage() && !strings.HasPrefix(p, "wiki/") && !strings.Contains(target, "://") {
		return "", "", "leads out of the wiki; link to " + RepositoryURL + "/blob/main/" + p
	}
	if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(p))); err != nil {
		return "", "", "no such file: " + p
	}
	return p, fragment, ""
}

func urlUnescape(s string) (string, error) {
	if !strings.Contains(s, "%") {
		return s, nil
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			hi, lo := unhex(s[i+1]), unhex(s[i+2])
			if hi < 0 || lo < 0 {
				return "", errors.New("bad escape")
			}
			b.WriteByte(byte(hi<<4 | lo))
			i += 2
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String(), nil
}

func unhex(c byte) int {
	switch {
	case '0' <= c && c <= '9':
		return int(c - '0')
	case 'a' <= c && c <= 'f':
		return int(c-'a') + 10
	case 'A' <= c && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

var (
	identifierInCode = regexp.MustCompile(`\b(?:CS|cs)_[A-Za-z0-9_]+\b`)
	identifierInDoc  = regexp.MustCompile(`\b(?:CS_[A-Z0-9_]{3,}|cs_[a-z0-9_]{3,})\b`)
)

// sourceFile reports whether a file of the repository is code or
// configuration, the places an identifier is defined or used.
func sourceFile(rel string) bool {
	if strings.HasSuffix(rel, "_test.go") || strings.HasPrefix(rel, "wiki/") || strings.HasPrefix(rel, "roadmap/") {
		return false
	}
	switch filepath.Ext(rel) {
	case ".go", ".sh", ".yaml", ".yml", ".json", ".py", ".js", ".toml", ".env":
		return true
	}
	base := filepath.Base(rel)
	return base == "Makefile" || strings.Contains(base, "Dockerfile")
}

// UnknownIdentifiers returns a line for each error code (CS_...), variable
// (CS_...) or metric and setting (cs_...) that docs name and that no code or
// configuration of the repository has. A name that ends in "_" stands for a
// family and needs one member. Names in the files of allowed may be gone:
// those files describe what earlier releases had.
func UnknownIdentifiers(root string, docs []Doc, allowed map[string]bool) ([]string, error) {
	known := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && skipDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		if !sourceFile(filepath.ToSlash(rel)) {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, id := range identifierInCode.FindAllString(string(raw), -1) {
			known[id] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	family := func(prefix string) bool {
		for id := range known {
			if strings.HasPrefix(id, prefix) {
				return true
			}
		}
		return false
	}
	var problems []string
	for _, d := range docs {
		if allowed[d.Path] {
			continue
		}
		for i, l := range strings.Split(d.Text, "\n") {
			for _, id := range identifierInDoc.FindAllString(l, -1) {
				if known[id] || strings.HasSuffix(id, "_") && family(id) {
					continue
				}
				problems = append(problems, d.Path+":"+itoa(i+1)+": "+id)
			}
		}
	}
	return problems, nil
}
