package doccheck

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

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
