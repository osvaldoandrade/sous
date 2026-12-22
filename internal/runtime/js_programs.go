package runtime

import (
	"crypto/sha256"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/bundle"
)

// jsPrograms compiles the code of cs-js functions into goja programs, once
// for each content, and keeps them in a CodeCache. A goja program is
// immutable and bound to no runtime: every invocation runs it in a goja
// runtime of its own, so that none reaches the state of another.
type jsPrograms struct{ cache *CodeCache }

// jsCompiledBytesPerByte is about how much memory a goja program takes for
// each byte of the source it was compiled from: a little over 7, measured on
// functions of 220 KB and of 2 MB.
const jsCompiledBytesPerByte = 8

// The kinds of cs-js code in the keys of a CodeCache. What is compiled from
// the same bytes differs between them.
const (
	jsFunctionKey = "cs-js/function/"
	jsModuleKey   = "cs-js/module/"
)

// jsCode is code of a function ready to run in a goja runtime: compiled, or,
// when it does not compile, the source whose run tells why.
type jsCode struct {
	program *goja.Program
	source  string
}

// run runs the code at the top level of rt.
func (c jsCode) run(rt *goja.Runtime) (goja.Value, error) {
	if c.program != nil {
		return rt.RunProgram(c.program)
	}
	// Code that does not compile fails as it always did: with the error goja
	// reports in rt when it runs the source.
	return rt.RunString(c.source)
}

// function returns function.js compiled, its imports and its default export
// rewritten for the runtime (see loadHandler).
func (p jsPrograms) function(code []byte) jsCode {
	return p.compiled(codeKey(jsFunctionKey, code, ""), func() string {
		return transformESModule(rewriteImportStatements(string(code)))
	})
}

// module returns a module of the import map compiled, its imports and
// exports rewritten for __cs_require, once its bytes were found to be those
// the import map names by integrity. The key holds both the digest of the
// bytes and the integrity they were checked against, so that code is found
// in the cache only for the bytes and the integrity it was checked for.
func (p jsPrograms) module(code []byte, integrity string) (jsCode, error) {
	key := codeKey(jsModuleKey, code, integrity)
	if cached, ok := p.cache.Get(key); ok {
		return cached.(jsCode), nil
	}
	if err := bundle.VerifyImportBytes(integrity, code); err != nil {
		return jsCode{}, err
	}
	return p.compile(key, rewriteImportStatements(rewriteExportStatements(string(code)))), nil
}

// compiled returns the code kept under key, or compiles what source returns
// and keeps it there.
func (p jsPrograms) compiled(key string, source func() string) jsCode {
	if cached, ok := p.cache.Get(key); ok {
		return cached.(jsCode)
	}
	return p.compile(key, source())
}

// compile compiles source as goja runs a script, and keeps the program under
// key. Source that does not compile is not kept.
func (p jsPrograms) compile(key, source string) jsCode {
	program, err := goja.Compile("", source, false)
	if err != nil {
		return jsCode{source: source}
	}
	code := jsCode{program: program}
	p.cache.Put(key, code, int64(len(source))*jsCompiledBytesPerByte, nil)
	return code
}

// codeKey names code of a kind by the digest of its bytes and what else it
// was compiled or checked for.
func codeKey(kind string, code []byte, also string) string {
	digest := sha256.Sum256(code)
	return kind + string(digest[:]) + also
}
