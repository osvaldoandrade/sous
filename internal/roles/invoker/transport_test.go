package invoker

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/tikti"
)

// The processes that reach an invoker that runs apart close an idle
// connection to it before its server does: an invocation never goes out on a
// connection the server is closing, which it could not be sent again over.
func TestClientsOfTheInvokerCloseIdleConnectionsFirst(t *testing.T) {
	if tikti.IdleConnTimeout >= serverIdleTimeout {
		t.Fatalf("clients keep an idle connection for %v, the invoker's server for %v", tikti.IdleConnTimeout, serverIdleTimeout)
	}
}
