package invoker

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/invoke"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

type heartbeatRecorder struct{}

func (heartbeatRecorder) RecordActivityTaskHeartbeat(context.Context, []byte, []byte) (bool, error) {
	return false, nil
}

// The functions the invoker runs record their heartbeats through the Cadence
// heartbeats of the process, inside the invoker and in processes of their
// own alike.
func TestTheInvokerGivesFunctionsTheCadenceHeartbeats(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	cfg.CSInvokerPool.Isolation.Mode = config.IsolationNone
	installation, err := invoke.NewInstallation(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wiring runtime.Wiring
	heartbeats := heartbeatRecorder{}
	deps := roles.Deps{
		Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil), Installation: installation,
		CadenceHeartbeats: heartbeats,
		Runtimes: func(w runtime.Wiring) *runtime.Registry {
			wiring = w
			return testRuntimes(w)
		},
	}
	e, err := New(deps)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if wiring.Cadence != heartbeats {
		t.Fatalf("the runtimes record heartbeats through %T, not the process's Cadence heartbeats", wiring.Cadence)
	}
}
