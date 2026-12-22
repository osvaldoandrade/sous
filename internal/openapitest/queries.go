package openapitest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

// CheckQueryParameters reports every query parameter that the handler of an
// operation of server reads and the document does not declare for the
// operation, and every one the document declares that the handler does not
// read. dir is the directory of the package of the handlers, whose source
// says what they read: r.URL.Query().Get("name") or Has("name"), directly or
// through a variable, in the handler and in the functions and methods of the
// package it calls. A use of r.URL.Query() that is not one of these is
// reported, so that no read goes unseen.
func CheckQueryParameters(t testing.TB, router chi.Router, server, dir string) {
	t.Helper()
	pkg, err := parsePackage(dir)
	if err != nil {
		t.Fatalf("parse the package of the handlers: %v", err)
	}
	handlers := map[string]http.Handler{}
	if err := chi.Walk(router, func(method, route string, h http.Handler, _ ...func(http.Handler) http.Handler) error {
		handlers[method+" "+DocumentPath(route)] = h
		return nil
	}); err != nil {
		t.Fatalf("walk the router: %v", err)
	}
	doc := Load(t)
	for _, o := range doc.Operations() {
		if !slices.Contains(doc.Servers(o), server) {
			continue
		}
		h, ok := handlers[o.String()]
		if !ok {
			continue // CheckRoutes reports it
		}
		read, problems := pkg.queryReads(h)
		for _, p := range problems {
			t.Errorf("%s: %s", o, p)
		}
		declared := declaredQueryParameters(doc, o)
		for _, name := range read {
			if !slices.Contains(declared, name) {
				t.Errorf("%s: the handler reads the query parameter %q, which the document does not declare", o, name)
			}
		}
		for _, name := range declared {
			if !slices.Contains(read, name) {
				t.Errorf("%s: the document declares the query parameter %q, which the handler does not read", o, name)
			}
		}
	}
}

func declaredQueryParameters(doc Document, o Operation) []string {
	var out []string
	for _, p := range doc.Parameters(o) {
		if p["in"] == "query" {
			name, _ := p["name"].(string)
			out = append(out, name)
		}
	}
	return out
}

// sourcePackage is the non-test source of a package: its name, its
// functions by name, and its methods by "Type.name".
type sourcePackage struct {
	name  string
	funcs map[string]*ast.FuncDecl
}

func parsePackage(dir string) (*sourcePackage, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	out := &sourcePackage{funcs: map[string]*ast.FuncDecl{}}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, e.Name()), nil, 0)
		if err != nil {
			return nil, err
		}
		out.name = f.Name.Name
		for _, decl := range f.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
				out.funcs[funcKey(fn)] = fn
			}
		}
	}
	return out, nil
}

// funcKey is "name" for a function and "Type.name" for a method.
func funcKey(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	typ := fn.Recv.List[0].Type
	if star, ok := typ.(*ast.StarExpr); ok {
		typ = star.X
	}
	if ident, ok := typ.(*ast.Ident); ok {
		return ident.Name + "." + fn.Name.Name
	}
	return fn.Name.Name
}

// handlerKey returns the name of the package of the function h is, and its
// funcKey, from the name the runtime gives the function, such as
// ".../control.(*server).readFunction-fm". It returns false when h is not a
// function.
func handlerKey(h http.Handler) (pkg, key string, ok bool) {
	v := reflect.ValueOf(h)
	if v.Kind() != reflect.Func {
		return "", "", false
	}
	name := runtime.FuncForPC(v.Pointer()).Name()
	name = name[strings.LastIndex(name, "/")+1:]
	pkg, name, _ = strings.Cut(name, ".")
	name = strings.TrimSuffix(name, "-fm")
	return pkg, strings.NewReplacer("(*", "", ")", "").Replace(name), true
}

// queryReads returns the query parameters h reads, sorted, and what keeps
// them from being known.
func (p *sourcePackage) queryReads(h http.Handler) ([]string, []string) {
	pkg, key, ok := handlerKey(h)
	if !ok || pkg != p.name {
		return nil, nil // a handler of another package, such as the metrics
	}
	if strings.Contains(key, ".func") {
		return nil, []string{"the handler is a function literal: make it a function or a method, so that its reads can be checked"}
	}
	if _, ok := p.funcs[key]; !ok {
		return nil, []string{"the handler " + key + " is not in package " + p.name}
	}
	w := &queryWalker{pkg: p, seen: map[string]bool{}, reads: map[string]bool{}}
	w.walk(key)
	var reads []string
	for name := range w.reads {
		reads = append(reads, name)
	}
	slices.Sort(reads)
	return reads, w.problems
}

type queryWalker struct {
	pkg      *sourcePackage
	seen     map[string]bool
	reads    map[string]bool
	problems []string
}

// walk records the reads of the function key and of what it calls.
func (w *queryWalker) walk(key string) {
	fn, ok := w.pkg.funcs[key]
	if !ok || w.seen[key] {
		return
	}
	w.seen[key] = true
	recvType, _, isMethod := strings.Cut(key, ".")
	recvName := ""
	if isMethod && len(fn.Recv.List[0].Names) > 0 {
		recvName = fn.Recv.List[0].Names[0].Name
	}
	w.readsIn(key, fn.Body)
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch f := call.Fun.(type) {
		case *ast.Ident:
			w.walk(f.Name)
		case *ast.SelectorExpr:
			if x, ok := f.X.(*ast.Ident); ok && recvName != "" && x.Name == recvName {
				w.walk(recvType + "." + f.Sel.Name)
			}
		}
		return true
	})
}

// readsIn records the parameters body reads through r.URL.Query(), and
// reports any other use of it.
func (w *queryWalker) readsIn(where string, body *ast.BlockStmt) {
	vars := map[string]bool{}
	var stack []ast.Node
	ast.Inspect(body, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		stack = append(stack, n)
		switch v := n.(type) {
		case *ast.CallExpr:
			if isURLQuery(v) {
				w.queryCall(where, stack, vars)
			}
		case *ast.Ident:
			if vars[v.Name] && !isSelectorName(stack) {
				w.queryVar(where, stack)
			}
		}
		return true
	})
}

// isSelectorName reports whether the identifier on top of stack is the name
// a selector picks, as q in x.q, rather than a variable.
func isSelectorName(stack []ast.Node) bool {
	sel, ok := stack[len(stack)-2].(*ast.SelectorExpr)
	return ok && sel.Sel == stack[len(stack)-1]
}

// isURLQuery reports whether call is <expr>.URL.Query().
func isURLQuery(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Query" {
		return false
	}
	url, ok := sel.X.(*ast.SelectorExpr)
	return ok && url.Sel.Name == "URL"
}

// queryCall handles the r.URL.Query() call at the top of stack: a read, or
// the definition of a variable that holds the query.
func (w *queryWalker) queryCall(where string, stack []ast.Node, vars map[string]bool) {
	parent := stack[len(stack)-2]
	if assign, ok := parent.(*ast.AssignStmt); ok && len(assign.Lhs) == 1 {
		if ident, ok := assign.Lhs[0].(*ast.Ident); ok {
			vars[ident.Name] = true
			return
		}
	}
	w.read(where, stack[:len(stack)-1])
}

// queryVar handles a use of a variable that holds the query: a read, or its
// definition.
func (w *queryWalker) queryVar(where string, stack []ast.Node) {
	if assign, ok := stack[len(stack)-2].(*ast.AssignStmt); ok && slices.Contains(assign.Lhs, ast.Expr(stack[len(stack)-1].(*ast.Ident))) {
		return
	}
	w.read(where, stack[:len(stack)-1])
}

// read records the parameter of a Get or Has whose receiver is the query,
// with the parent of the query on top of stack.
func (w *queryWalker) read(where string, stack []ast.Node) {
	if len(stack) >= 2 {
		sel, ok := stack[len(stack)-1].(*ast.SelectorExpr)
		call, isCall := stack[len(stack)-2].(*ast.CallExpr)
		if ok && isCall && (sel.Sel.Name == "Get" || sel.Sel.Name == "Has") && len(call.Args) == 1 {
			if lit, ok := call.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
				name, _ := strconv.Unquote(lit.Value)
				w.reads[name] = true
				return
			}
		}
	}
	w.problems = append(w.problems, where+" uses the query in a way the check cannot read: use Get or Has with a literal name")
}
