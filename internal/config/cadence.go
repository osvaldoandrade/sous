package config

import (
	"errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// CadencePoller configures the Cadence role (cs_cadence_poller), and how
// every role reaches Cadence: the poller takes tasks from it, and the invoker
// records the heartbeats of the activities it runs.
type CadencePoller struct {
	Cadence CadenceFrontend `yaml:"cadence"`
	// TenantDomains are the Cadence domains of each tenant: the domains
	// its worker bindings may poll and its functions may act on. A domain
	// belongs to one tenant at most, and a tenant left out uses none.
	TenantDomains  domain.CadenceDomains `yaml:"tenant_domains"`
	RefreshSeconds int                   `yaml:"refresh_seconds"`
	// Heartbeat bounds the heartbeats of each activity that go to Cadence:
	// at most MaxPerSecond a second; the others get the answer of the last.
	Heartbeat struct {
		MaxPerSecond int `yaml:"max_per_second"`
	} `yaml:"heartbeat"`
	Limits struct {
		MaxInflightTasksDefault int `yaml:"max_inflight_tasks_default"`
	} `yaml:"limits"`
	// HTTP is the listener of the role, which serves its probes and its
	// metrics.
	HTTP struct {
		// Addr is where it listens. A configuration file that names none
		// gets DefaultCadencePollerAddr.
		Addr string `yaml:"addr"`
	} `yaml:"http"`
}

// DefaultCadencePollerAddr is where the Cadence poller listens when the
// configuration file does not say: the port the role had while its address
// could not be set, so that an installation that names none keeps it.
const DefaultCadencePollerAddr = ":8084"

// CadenceFrontend is where the gRPC API of the Cadence frontend is
// (uber.cadence.api.v1), and how to reach it.
type CadenceFrontend struct {
	// Addr is its host:port; a host alone uses port 7833. Empty means the
	// installation has no Cadence: the cadence role then refuses to start.
	// CS_CADENCE_ADDR overrides it.
	Addr string `yaml:"addr"`
	// Identity names the process to Cadence in polls and answers. Empty
	// means sous@<hostname>. A binding's worker_id names its polls.
	Identity string     `yaml:"identity"`
	TLS      CadenceTLS `yaml:"tls"`
}

// CadenceTLS secures the connection to the Cadence frontend. Without Enabled
// the connection is plain gRPC.
type CadenceTLS struct {
	Enabled bool `yaml:"enabled"`
	// CAFile is a PEM bundle of the authorities the frontend's certificate
	// must come from. Empty means those of the system.
	CAFile string `yaml:"ca_file"`
	// CertFile and KeyFile are the client certificate, for a frontend that
	// asks for one. Both or neither.
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
	// ServerName is the name the frontend's certificate must have, when it
	// is not the host of Addr.
	ServerName string `yaml:"server_name"`
}

// validate refuses a client certificate without its key, or a key without
// its certificate, and a domain given to two tenants.
func (c CadencePoller) validate() error {
	if tls := c.Cadence.TLS; (tls.CertFile == "") != (tls.KeyFile == "") {
		return errors.New("cs_cadence_poller.cadence.tls: cert_file and key_file go together")
	}
	if err := c.TenantDomains.Validate(); err != nil {
		return fmt.Errorf("cs_cadence_poller.tenant_domains: %w", err)
	}
	return nil
}

// Scheduler is ignored. Schedules are produced by codeQ, and Sous has no
// scheduler of its own any more; the block (cs_scheduler) is still read so
// that older files load.
type Scheduler struct {
	TickMS         int `yaml:"tick_ms"`
	MaxCatchupTick int `yaml:"max_catchup_ticks"`
	LeaderElection struct {
		Enabled   bool   `yaml:"enabled"`
		LeaseName string `yaml:"lease_name"`
	} `yaml:"leader_election"`
}
