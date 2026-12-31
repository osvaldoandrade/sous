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
type jsPrograms struct {
	cache *CodeCache
	// timing, when not nil, is what an invocation spends on its code.
	timing *Timing
}

// timed returns the programs as one invocation uses them: what it spends
// on its code goes to t.
func (p jsPrograms) timed(t *Timing) jsPrograms {
	p.timing = t
	return p
}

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
// rewritten for the runtime (see loadHandler). code is function.js of the
// bundle opened, which holds its digest.
func (p jsPrograms) function(opened *OpenBundle, code []byte) jsCode {
	done := p.timing.compiling()
	key := codeKey(jsFunctionKey, opened.SumOf("function.js", code), "")
	if cached, ok := p.cache.Get(key); ok {
		done(true)
		return cached.(jsCode)
	}
	compiled := p.compile(key, transformESModule(rewriteImportStatements(string(code))))
	done(false)
	return compiled
}

// module returns a module of the import map compiled, its imports and
// exports rewritten for __cs_require and its names in a scope of their own
// (see moduleScope), once its bytes were found to be those
// the import map names by integrity. code is the file path of the bundle
// opened, which holds its digest. The key holds both the digest of the bytes
// and the integrity they were checked against, so that code is found in the
// cache only for the bytes and the integrity it was checked for.
func (p jsPrograms) module(opened *OpenBundle, path string, code []byte, integrity string) (jsCode, error) {
	done := p.timing.compiling()
	key := codeKey(jsModuleKey, opened.SumOf(path, code), integrity)
	if cached, ok := p.cache.Get(key); ok {
		done(true)
		return cached.(jsCode), nil
	}
	defer done(false)
	if err := bundle.VerifyImportBytes(integrity, code); err != nil {
		return jsCode{}, err
	}
	return p.compile(key, moduleScope(rewriteImportStatements(rewriteExportStatements(string(code))))), nil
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
func codeKey(kind string, digest [sha256.Size]byte, also string) string {
	return kind + string(digest[:]) + also
}
