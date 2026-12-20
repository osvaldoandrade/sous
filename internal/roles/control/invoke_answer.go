package control

import (
	"net/http"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// writeInvokeResult answers a call that waited for its function with the
// outcome: 200 with it, also when the function failed, but 504
// CS_RUNTIME_TIMEOUT, which names the activation, when the function did not
// end by its deadline.
func writeInvokeResult(w http.ResponseWriter, r *http.Request, res domain.InvocationResult) {
	if res.TimedOut() {
		httpx.WriteHTTP(w, res.TimeoutError(), requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, invokeResultOf(res))
}
