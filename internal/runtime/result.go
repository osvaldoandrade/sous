package runtime

import (
	"encoding/json"
	"math"
	"sort"
	"unicode/utf8"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// CapResult cuts res so that it takes at most maxBytes encoded as JSON, the
// form in which it is stored and sent, and reports whether it cut anything.
// Every runtime passes the result of a function through it.
//
// The end of the body goes: never the middle of a character, and a base64
// body keeps whole groups of four characters, so that it still decodes. The
// status and the headers are kept, unless they alone take more than
// maxBytes; then only the status is. A result that fits, or a maxBytes of
// zero or less, leaves res as it is.
func CapResult(res *domain.FunctionResponse, maxBytes int) (*domain.FunctionResponse, bool) {
	if res == nil || maxBytes <= 0 || jsonSize(*res) <= maxBytes {
		return res, false
	}
	cut := *res
	cut.Body = ""
	if jsonSize(cut) > maxBytes {
		cut.Headers = nil
		return &cut, true
	}
	cut.Body = res.Body[:keptBodyBytes(cut, res.Body, maxBytes)]
	return &cut, true
}

// keptBodyBytes is how much of body a response like empty, which has no
// body, keeps within maxBytes. Each byte of a body takes at least one byte
// encoded, so no more than maxBytes of it are ever tried.
func keptBodyBytes(empty domain.FunctionResponse, body string, maxBytes int) int {
	room := maxBytes - jsonSize(empty) - bodyFieldSize(empty)
	fits := func(n int) bool { return n == 0 || jsonSize(body[:n]) <= room }
	cutAt := func(n int) int { return bodyCut(body, n, empty.IsBase64Encoded) }
	limit := min(len(body), max(room, 0))
	// The first cut that does not fit; the one before it is the longest
	// that does. A longer body never takes fewer bytes encoded.
	first := sort.Search(limit+1, func(i int) bool { return !fits(cutAt(i)) })
	n := cutAt(max(first-1, 0))
	// A body that is not valid UTF-8 may encode shorter at a longer cut.
	for !fits(n) {
		n = cutAt(n - 1)
	}
	return n
}

// bodyFieldSize is what a body adds to the encoding of a response besides
// the encoded body itself: its name and the separators.
func bodyFieldSize(empty domain.FunctionResponse) int {
	withBody := empty
	withBody.Body = "a"
	return jsonSize(withBody) - jsonSize(empty) - jsonSize(withBody.Body)
}

// bodyCut moves a cut of body at n back to where the body may be cut: the
// start of a character, or, in a base64 body, the end of a group of four.
func bodyCut(body string, n int, isBase64 bool) int {
	if isBase64 {
		return n - n%4
	}
	for back := 0; back < utf8.UTFMax-1 && n > 0 && n < len(body) && !utf8.RuneStart(body[n]); back++ {
		n--
	}
	return n
}

// jsonSize is how many bytes v takes encoded as JSON. It is only given
// strings and responses, which always encode; anything else counts as too
// large to keep.
func jsonSize(v any) int {
	raw, err := json.Marshal(v)
	if err != nil {
		return math.MaxInt
	}
	return len(raw)
}
