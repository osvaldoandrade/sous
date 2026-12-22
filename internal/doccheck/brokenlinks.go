package doccheck

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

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
			raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(p))) //nolint:gosec // G304: resolve keeps p inside the repository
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
			if file == "" || fragment == "" || !hasAnchors(file) {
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

// hasAnchors reports whether a file of the repository is a document whose
// headings and ids a fragment can name.
func hasAnchors(file string) bool {
	return strings.HasSuffix(file, ".md") || strings.HasSuffix(file, ".html")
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
	target, fragment, _ = strings.Cut(target, "#")
	target, _, _ = strings.Cut(target, "?")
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
			hi, hiOK := unhex(s[i+1])
			lo, loOK := unhex(s[i+2])
			if !hiOK || !loOK {
				return "", errors.New("bad escape")
			}
			b.WriteByte(hi<<4 | lo)
			i += 2
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String(), nil
}

// unhex returns the value of a hexadecimal digit, and false for any other
// byte.
func unhex(c byte) (byte, bool) {
	switch {
	case '0' <= c && c <= '9':
		return c - '0', true
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10, true
	case 'A' <= c && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}
