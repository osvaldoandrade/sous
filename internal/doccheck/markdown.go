package doccheck

import (
	"regexp"
	"strings"
)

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
