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
	repo := os.DirFS(root)
	var docs []Doc
	err := walkFiles(repo, func(path string) error {
		if !strings.HasSuffix(path, ".md") && path != "index.html" {
			return nil
		}
		raw, err := fs.ReadFile(repo, path)
		if err != nil {
			return err
		}
		docs = append(docs, Doc{Path: path, Text: string(raw)})
		return nil
	})
	return docs, err
}

// walkFiles calls visit with the path of every file of repo, outside the
// directories that skipDir leaves out. The path is relative to the root of
// repo, with forward slashes.
func walkFiles(repo fs.FS, visit func(path string) error) error {
	return fs.WalkDir(repo, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != "." && skipDir(d.Name()) {
				return fs.SkipDir
			}
			return nil
		}
		return visit(path)
	})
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
