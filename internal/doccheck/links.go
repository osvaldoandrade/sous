package doccheck

import (
	"html"
	"regexp"
	"strings"
)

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
