package control

import (
	"cmp"
	"net/http"

	"github.com/osvaldoandrade/sous/internal/app/activations"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// activationLister lists the activations of the server's storage.
func (s *server) activationLister() *activations.Lister {
	return activations.NewLister(s.store)
}

// listActivations answers a page of the finished activations of the tenant,
// newest first, that the query selects.
func (s *server) listActivations(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:activation:read")
	if !ok {
		return
	}
	q := r.URL.Query()
	page, pageErr := pageOf(r)
	since, sinceErr := millisOf("since", q.Get("since"))
	until, untilErr := millisOf("until", q.Get("until"))
	if err := cmp.Or(pageErr, sinceErr, untilErr); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	items, next, err := s.activationLister().List(r.Context(), tenant, activations.Query{
		Namespace: q.Get("namespace"), Function: q.Get("function"), Status: q.Get("status"),
		SinceMS: since, UntilMS: until, Page: page,
	})
	writeList(w, r, listOf(items, activationOf, next), err)
}
