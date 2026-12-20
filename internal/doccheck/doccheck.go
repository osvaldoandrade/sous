// Package doccheck reads the documentation of the repository so that tests
// can hold it to the code: every link must lead somewhere, and every `cs`
// command it shows must exist (see cmd/cs-cli/docs_test.go).
package doccheck

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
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
