package control

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/paging"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// Every list of the control plane takes the query parameters limit and
// cursor, and answers an api.List: a page of items and the cursor of the
// next page. See internal/app/paging.

// pageOf reads the page a list request asks for. A bad limit or cursor is
// CS_VALIDATION_FAILED.
func pageOf(r *http.Request) (paging.Request, error) {
	q := r.URL.Query()
	return paging.Parse(q.Get("limit"), q.Get("cursor"))
}

// millisOf reads the value of the query parameter name, a time in Unix
// milliseconds: 0 when it is empty, and CS_VALIDATION_FAILED when it is not
// a number from 0 on.
func millisOf(name, value string) (int64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, nil
	}
	ms, err := strconv.ParseInt(value, 10, 64)
	if err != nil || ms < 0 {
		return 0, cserrors.New(cserrors.CSValidationFailed, name+": must be a time in Unix milliseconds")
	}
	return ms, nil
}

// listOf is the answer of a list: the wire form of each item, never null,
// and the cursor of the next page.
func listOf[T, U any](items []T, f func(T) U, next string) api.List[U] {
	out := make([]U, len(items))
	for i, v := range items {
		out[i] = f(v)
	}
	return api.List[U]{Items: out, NextCursor: next}
}

// writeList answers a list request with list, or with err when it is set.
func writeList[U any](w http.ResponseWriter, r *http.Request, list api.List[U], err error) {
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, list)
}
