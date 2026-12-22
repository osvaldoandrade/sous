// Package paging is how every list of the API is cut into pages: a limit,
// between 1 and MaxLimit with DefaultLimit when none is given, and an opaque
// cursor that names where the next page starts. A use case reads a Request
// with Parse, cuts its sorted items with Slice (or asks its store for the
// items after Request.After), and answers the cursor that NextCursor gives.
package paging

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// The limits of a page.
const (
	DefaultLimit = 100
	MaxLimit     = 500
)

// Request is a page asked for: how many items at most, and the sort key of
// the last item of the page before, empty for the first page.
type Request struct {
	Limit int
	After string
}

// Parse reads the limit and cursor query parameters of a list. An empty limit
// is DefaultLimit; a limit that is not a number from 1 to MaxLimit, or a
// cursor this package did not make, is a CS_VALIDATION_FAILED error naming
// the parameter.
func Parse(limit, cursor string) (Request, error) {
	r := Request{Limit: DefaultLimit}
	if limit = strings.TrimSpace(limit); limit != "" {
		n, err := strconv.Atoi(limit)
		if err != nil || n < 1 || n > MaxLimit {
			return Request{}, cserrors.New(cserrors.CSValidationFailed,
				fmt.Sprintf("limit: must be a number from 1 to %d", MaxLimit))
		}
		r.Limit = n
	}
	if cursor = strings.TrimSpace(cursor); cursor != "" {
		after, err := decode(cursor)
		if err != nil {
			return Request{}, cserrors.New(cserrors.CSValidationFailed, "cursor: not a cursor of this list")
		}
		r.After = after
	}
	return r, nil
}

// NextCursor is the cursor of the page after one whose last item has the sort
// key last, or "" when that page was the last.
func NextCursor(last string, more bool) string {
	if !more {
		return ""
	}
	return encode(last)
}

// Slice cuts the page r asks for out of items, which must be sorted by key in
// ascending order, and returns it with the cursor of the next page.
func Slice[T any](items []T, key func(T) string, r Request) (page []T, next string) {
	start := 0
	if r.After != "" {
		for start < len(items) && key(items[start]) <= r.After {
			start++
		}
	}
	end := min(start+r.Limit, len(items))
	page = items[start:end]
	if len(page) == 0 {
		return page, ""
	}
	return page, NextCursor(key(page[len(page)-1]), end < len(items))
}

const prefix = "v1:"

func encode(key string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(prefix + key))
}

func decode(cursor string) (string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", err
	}
	key, ok := strings.CutPrefix(string(raw), prefix)
	if !ok {
		return "", fmt.Errorf("unknown cursor version")
	}
	return key, nil
}
