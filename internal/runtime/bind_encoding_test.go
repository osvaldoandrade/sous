package runtime

import (
	"testing"
	"time"
)

// evaluated runs a function that answers { got: expr } and returns got as
// JSON.
func evaluated(t *testing.T, expr string) string {
	t.Helper()
	got := answer(t, runFunction(t, nil, `const codes = (s) => Array.from(s, (c) => c.codePointAt(0))
export default async function() { return { got: `+expr+` } }`))
	return mustJSON(t, got["got"])
}

// thrown is the name of what expr throws, or "none".
func thrown(expr string) string {
	return `(() => { try { ` + expr + `; return "none" } catch (e) { return e.name } })()`
}

// cs-js has the Web's atob and btoa, under their names and with their
// behaviour: base64 to a string of bytes and back.
func TestAtobAndBtoa(t *testing.T) {
	cases := []struct{ name, expr, want string }{
		{"decode", `atob("aGk=")`, `"hi"`},
		{"decode without padding", `atob("aGk")`, `"hi"`},
		{"decode around spaces", `atob(" aG\nk= ")`, `"hi"`},
		{"decode bytes", `Array.from(atob("AAEC/w=="), (c) => c.charCodeAt(0))`, `[0,1,2,255]`},
		{"decode nothing", `atob("")`, `""`},
		{"one character too many", thrown(`atob("aGk==")`), `"InvalidCharacterError"`},
		{"a lone character", thrown(`atob("a")`), `"InvalidCharacterError"`},
		{"a character outside the alphabet", thrown(`atob("a*b=")`), `"InvalidCharacterError"`},
		{"the url alphabet", thrown(`atob("_w==")`), `"InvalidCharacterError"`},
		{"padding inside", thrown(`atob("aG=k")`), `"InvalidCharacterError"`},
		{"no argument", thrown(`atob()`), `"TypeError"`},
		{"encode", `btoa("hi")`, `"aGk="`},
		{"encode bytes", `btoa(String.fromCharCode(0, 1, 2, 255))`, `"AAEC/w=="`},
		{"encode nothing", `btoa("")`, `""`},
		{"encode what is not a byte", thrown(`btoa("✓")`), `"InvalidCharacterError"`},
		{"encode a lone surrogate", thrown(`btoa("\uD800")`), `"InvalidCharacterError"`},
		{"an error of its own", `(() => { try { atob("a") } catch (e) { return [e instanceof Error, e.message.length > 0] } })()`, `[true,true]`},
		{"round trip", `btoa(atob("AAEC/w=="))`, `"AAEC/w=="`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := evaluated(t, tc.expr); got != tc.want {
				t.Fatalf("%s = %s, want %s", tc.expr, got, tc.want)
			}
		})
	}
}

// cs-js has the Web's TextEncoder and TextDecoder for UTF-8, under their
// names and with their behaviour.
func TestTextEncoderAndTextDecoder(t *testing.T) {
	cases := []struct{ name, expr, want string }{
		{"encode", `Array.from(new TextEncoder().encode("é✓"))`, `[195,169,226,156,147]`},
		{"encode a pair of surrogates", `Array.from(new TextEncoder().encode("😀"))`, `[240,159,152,128]`},
		{"encode a lone surrogate", `Array.from(new TextEncoder().encode("a\uD800"))`, `[97,239,191,189]`},
		{"encode nothing", `(() => { const b = new TextEncoder().encode(); return [b instanceof Uint8Array, b.length] })()`, `[true,0]`},
		{"encode what is not a string", `Array.from(new TextEncoder().encode(12))`, `[49,50]`},
		{"the encoding of an encoder", `new TextEncoder().encoding`, `"utf-8"`},
		{"an encoder of a subclass", `(() => { class Mine extends TextEncoder {}; const e = new Mine(); return [e instanceof Mine, e instanceof TextEncoder, e.encode("a")[0]] })()`, `[true,true,97]`},
		{"decode", `new TextDecoder().decode(new Uint8Array([104, 195, 169, 226, 156, 147]))`, `"hé✓"`},
		{"decode an array buffer", `new TextDecoder().decode(new Uint8Array([104, 105]).buffer)`, `"hi"`},
		{"decode a data view", `new TextDecoder().decode(new DataView(new Uint8Array([0, 104, 105]).buffer, 1))`, `"hi"`},
		{"decode part of a buffer", `new TextDecoder().decode(new Uint8Array(new Uint8Array([0, 104, 105, 0]).buffer, 1, 2))`, `"hi"`},
		{"decode nothing", `new TextDecoder().decode()`, `""`},
		{"what a decoder is", `(() => { const d = new TextDecoder(); return [d.encoding, d.fatal, d.ignoreBOM] })()`, `["utf-8",false,false]`},
		{"the options of a decoder", `(() => { const d = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }); return [d.fatal, d.ignoreBOM] })()`, `[true,true]`},
		{"labels of UTF-8", `["UTF8", " unicode-1-1-utf-8 ", "Utf-8", "x-unicode20utf8"].map((l) => new TextDecoder(l).encoding)`, `["utf-8","utf-8","utf-8","utf-8"]`},
		{"another encoding", thrown(`new TextDecoder("latin1")`), `"RangeError"`},
		{"a decoder of its own", `(() => { const o = {}; const d = TextDecoder.call(o); return [d !== o, d instanceof TextDecoder, Object.keys(o).length, Object.keys(d).length] })()`, `[true,true,0,0]`},
		{"decode on what is not a decoder", thrown(`TextDecoder.prototype.decode.call({}, new Uint8Array(1))`), `"TypeError"`},
		{"decode what is not bytes", thrown(`new TextDecoder().decode("abc")`), `"TypeError"`},
		{"bytes that are not UTF-8", `codes(new TextDecoder().decode(new Uint8Array([102, 255, 111, 0xE2, 0x82, 65, 0xED, 0xA0, 0x80])))`, `[102,65533,111,65533,65,65533,65533,65533]`},
		{"bytes that are not UTF-8, fatally", thrown(`new TextDecoder("utf-8", { fatal: true }).decode(new Uint8Array([255]))`), `"TypeError"`},
		{"a sequence cut at the end", `codes(new TextDecoder().decode(new Uint8Array([104, 0xE2, 0x9C])))`, `[104,65533]`},
		{"the mark of byte order", `new TextDecoder().decode(new Uint8Array([0xEF, 0xBB, 0xBF, 104]))`, `"h"`},
		{"the mark of byte order kept", `codes(new TextDecoder("utf-8", { ignoreBOM: true }).decode(new Uint8Array([0xEF, 0xBB, 0xBF, 104])))`, `[65279,104]`},
		{"a stream", `(() => { const d = new TextDecoder(); return d.decode(new Uint8Array([0xEF, 0xBB, 0xBF, 0xE2, 0x9C]), { stream: true }) + d.decode(new Uint8Array([0x93])) + d.decode(new Uint8Array([0xEF, 0xBB, 0xBF])) })()`, `"✓"`},
		{"a stream cut at the end", `(() => { const d = new TextDecoder(); return codes(d.decode(new Uint8Array([0xE2]), { stream: true }) + d.decode()) })()`, `[65533]`},
		{"round trip", `new TextDecoder().decode(new TextEncoder().encode("héllo ✓ 😀"))`, `"héllo ✓ 😀"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := evaluated(t, tc.expr); got != tc.want {
				t.Fatalf("%s = %s, want %s", tc.expr, got, tc.want)
			}
		})
	}
}

// cs-js has the methods ECMAScript adds to Uint8Array for base64,
// Uint8Array.fromBase64 and toBase64, with their options and their errors.
func TestUint8ArrayBase64(t *testing.T) {
	cases := []struct{ name, expr, want string }{
		{"decode", `Array.from(Uint8Array.fromBase64("AAEC/w=="))`, `[0,1,2,255]`},
		{"decode without padding", `Array.from(Uint8Array.fromBase64("AAEC/w"))`, `[0,1,2,255]`},
		{"decode around spaces", `Array.from(Uint8Array.fromBase64(" AA\tEC\n/w== "))`, `[0,1,2,255]`},
		{"decode the url alphabet", `Array.from(Uint8Array.fromBase64("AAEC_w", { alphabet: "base64url" }))`, `[0,1,2,255]`},
		{"what it decodes to", `Uint8Array.fromBase64("aGk=") instanceof Uint8Array`, `true`},
		{"decode text", `new TextDecoder().decode(Uint8Array.fromBase64("aMOp4pyT"))`, `"hé✓"`},
		{"loose bits", `Array.from(Uint8Array.fromBase64("AAF="))`, `[0,1]`},
		{"strict bits", thrown(`Uint8Array.fromBase64("AAF=", { lastChunkHandling: "strict" })`), `"SyntaxError"`},
		{"strict padding", thrown(`Uint8Array.fromBase64("AAE", { lastChunkHandling: "strict" })`), `"SyntaxError"`},
		{"strict and whole", `Array.from(Uint8Array.fromBase64("AAE=", { lastChunkHandling: "strict" }))`, `[0,1]`},
		{"stop before a partial chunk", `Array.from(Uint8Array.fromBase64("AAECAA", { lastChunkHandling: "stop-before-partial" }))`, `[0,1,2]`},
		{"stop before a partial padding", `Array.from(Uint8Array.fromBase64("AAECAA=", { lastChunkHandling: "stop-before-partial" }))`, `[0,1,2]`},
		{"a lone character", thrown(`Uint8Array.fromBase64("AAECA")`), `"SyntaxError"`},
		{"padding inside", thrown(`Uint8Array.fromBase64("AA=A")`), `"SyntaxError"`},
		{"after the padding", thrown(`Uint8Array.fromBase64("AA==AA==")`), `"SyntaxError"`},
		{"padding too early", thrown(`Uint8Array.fromBase64("A===")`), `"SyntaxError"`},
		{"the other alphabet", thrown(`Uint8Array.fromBase64("_w==")`), `"SyntaxError"`},
		{"the standard alphabet as url", thrown(`Uint8Array.fromBase64("/w==", { alphabet: "base64url" })`), `"SyntaxError"`},
		{"not a string", thrown(`Uint8Array.fromBase64(5)`), `"TypeError"`},
		{"an unknown alphabet", thrown(`Uint8Array.fromBase64("AA", { alphabet: "hex" })`), `"TypeError"`},
		{"an unknown handling", thrown(`Uint8Array.fromBase64("AA", { lastChunkHandling: "lenient" })`), `"TypeError"`},
		{"encode", `new Uint8Array([0, 1, 2, 255]).toBase64()`, `"AAEC/w=="`},
		{"encode the url alphabet without padding", `new Uint8Array([0, 1, 2, 255]).toBase64({ alphabet: "base64url", omitPadding: true })`, `"AAEC_w"`},
		{"encode part of a buffer", `new Uint8Array(new Uint8Array([9, 104, 105, 9]).buffer, 1, 2).toBase64()`, `"aGk="`},
		{"encode nothing", `new Uint8Array(0).toBase64()`, `""`},
		{"encode text", `new TextEncoder().encode("hé✓").toBase64()`, `"aMOp4pyT"`},
		{"encode what is not a Uint8Array", thrown(`Uint8Array.prototype.toBase64.call([1, 2])`), `"TypeError"`},
		{"encode with an unknown alphabet", thrown(`new Uint8Array(1).toBase64({ alphabet: "hex" })`), `"TypeError"`},
		{"round trip", `Uint8Array.fromBase64(new Uint8Array([250, 251, 252]).toBase64()).join()`, `"250,251,252"`},
		{"the names of the functions", `[atob.name, btoa.name, Uint8Array.fromBase64.name, Uint8Array.prototype.toBase64.name, TextEncoder.name, TextDecoder.prototype.decode.name]`, `["atob","btoa","fromBase64","toBase64","TextEncoder","decode"]`},
		{"methods of the standard", `[typeof Uint8Array.fromBase64, typeof Uint8Array.prototype.toBase64, Object.keys(Uint8Array).includes("fromBase64")]`, `["function","function",false]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := evaluated(t, tc.expr); got != tc.want {
				t.Fatalf("%s = %s, want %s", tc.expr, got, tc.want)
			}
		})
	}
}

// The helpers do what an author of a function needs: read the body of an
// HTTP request as text or JSON, and answer bytes.
func TestTheHelpersReadAndAnswerBodies(t *testing.T) {
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	manifest := baseManifest()
	src := `export default function(event) {
  const order = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.body)))
  return { statusCode: 200, body: new TextEncoder().encode("pedido " + order.id + " ✓").toBase64(), isBase64Encoded: true }
}`
	req := invocationReq("http", map[string]any{"body": "eyJpZCI6ICLDqTQyIn0=", "isBase64Encoded": true}, time.Now().Add(2*time.Second))
	out := r.Execute(t.Context(), buildBundle(t, manifest, src), req)
	if out.Status != "success" || out.Result == nil || out.Result.Body != "cGVkaWRvIMOpNDIg4pyT" || !out.Result.IsBase64Encoded {
		t.Fatalf("outcome = %s %+v %+v", out.Status, out.Error, out.Result)
	}
}
