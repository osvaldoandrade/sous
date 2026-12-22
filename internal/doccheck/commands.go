package doccheck

import (
	"html"
	"regexp"
	"strings"
)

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
