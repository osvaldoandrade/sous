package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// statelessRoots are the trees of packages that keep no state of their own
// between calls: what one run needs is in values it is given, so tests
// build those values instead of swapping globals.
var statelessRoots = []string{"internal/cli"}

// The CLI has no variable at the level of a package but what does not
// change: the sentinel errors made with errors.New, the files embedded by a
// directive, and the blank checks of method sets.
func TestTheCLIKeepsNoPackageState(t *testing.T) {
	visited := 0
	for _, root := range statelessRoots {
		// The tests run in internal/archtest.
		dir := filepath.Join("..", filepath.FromSlash(strings.TrimPrefix(root, "internal/")))
		err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			visited++
			for _, problem := range packageVariables(t, path) {
				t.Errorf("%s", problem)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if visited < 20 {
		t.Fatalf("read only %d files of %v", visited, statelessRoots)
	}
}

// packageVariables returns the variables of the file at path, at the level
// of its package, that may change.
func packageVariables(t *testing.T, path string) []string {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			vs := spec.(*ast.ValueSpec)
			if allowedVariable(gen, vs) {
				continue
			}
			for _, name := range vs.Names {
				out = append(out, fset.Position(name.Pos()).String()+": package variable "+name.Name)
			}
		}
	}
	return out
}

func allowedVariable(gen *ast.GenDecl, vs *ast.ValueSpec) bool {
	if len(vs.Names) == 1 && vs.Names[0].Name == "_" {
		return true
	}
	if hasEmbed(gen.Doc) || hasEmbed(vs.Doc) {
		return true
	}
	if len(vs.Values) != len(vs.Names) {
		return false
	}
	for _, v := range vs.Values {
		call, ok := v.(*ast.CallExpr)
		if !ok {
			return false
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "New" {
			return false
		}
		if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != "errors" {
			return false
		}
	}
	return true
}

// hasEmbed reports whether doc holds a go:embed directive.
func hasEmbed(doc *ast.CommentGroup) bool {
	if doc == nil {
		return false
	}
	for _, c := range doc.List {
		if strings.HasPrefix(c.Text, "//go:embed ") {
			return true
		}
	}
	return false
}

// The check refuses what may change and lets through what may not.
func TestPackageVariablesTellStateFromConstants(t *testing.T) {
	src := `package p

import (
	"embed"
	"errors"
)

//go:embed files
var files embed.FS

var ErrX = errors.New("x")

var _ error = (*T)(nil)

var hooks = map[string]func(){}

var now = time.Now

var (
	a, b = errors.New("a"), errors.New("b")
	count int
)
`
	path := filepath.Join(t.TempDir(), "p.go")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, p := range packageVariables(t, path) {
		names = append(names, p[strings.LastIndex(p, " ")+1:])
	}
	if got := strings.Join(names, ","); got != "hooks,now,count" {
		t.Fatalf("got %s", got)
	}
}
