package api_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"regexp"
	"slices"
	"strconv"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// codes returns the constants of type typeName that the Go file at path
// declares, with the comment of each, in the order of the file.
func codes(t *testing.T, path, typeName string) (values, comments []string) {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			value := spec.(*ast.ValueSpec)
			if ident, ok := value.Type.(*ast.Ident); !ok || ident.Name != typeName {
				continue
			}
			for _, v := range value.Values {
				code, err := strconv.Unquote(v.(*ast.BasicLit).Value)
				if err != nil {
					t.Fatal(err)
				}
				values = append(values, code)
				comments = append(comments, value.Doc.Text())
			}
		}
	}
	return values, comments
}

// The codes a client can branch on are the codes the server has: the
// constants of api.ErrorCode and of internal/errors are the same set.
func TestTheErrorCodesAreTheCodesOfTheServer(t *testing.T) {
	public, _ := codes(t, "errors.go", "ErrorCode")
	server, _ := codes(t, "../internal/errors/errors.go", "Code")
	if len(server) == 0 || len(public) == 0 {
		t.Fatalf("found %d codes in internal/errors and %d in api", len(server), len(public))
	}
	slices.Sort(public)
	slices.Sort(server)
	if !slices.Equal(public, server) {
		t.Errorf("api.ErrorCode and internal/errors differ:\n api:    %v\n server: %v", public, server)
	}
	if len(slices.Compact(slices.Clone(public))) != len(public) {
		t.Error("api.ErrorCode declares a code twice")
	}
}

var trailingStatus = regexp.MustCompile(`\b([1-5][0-9][0-9])\.\s*$`)

// The comment of each code ends with the status the server answers it with.
func TestTheCommentOfEachCodeNamesItsStatus(t *testing.T) {
	values, comments := codes(t, "errors.go", "ErrorCode")
	if len(values) == 0 {
		t.Fatal("found no codes in errors.go")
	}
	for i, code := range values {
		m := trailingStatus.FindStringSubmatch(comments[i])
		if m == nil {
			t.Errorf("the comment of %s does not end with its status", code)
			continue
		}
		if want := httpx.StatusCode(cserrors.Code(code)); m[1] != strconv.Itoa(want) {
			t.Errorf("the comment of %s says %s; the server answers %d", code, m[1], want)
		}
	}
}

// A code converts to and from the server's without a table.
func TestAnErrorCodeIsTheStringOfTheServersCode(t *testing.T) {
	if api.ErrorCode(cserrors.CSNotFound) != api.CodeNotFound || string(api.CodeInternal) != string(cserrors.CSInternal) {
		t.Fatal("the codes of api and internal/errors are not the same strings")
	}
}
