package doccheck

import (
	"html"
	"regexp"
	"strings"
	"unicode"
)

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
