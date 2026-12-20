package config

// CadencePoller configures the Cadence role (cs_cadence_poller).
type CadencePoller struct {
	Cadence struct {
		Addr string `yaml:"addr"`
	} `yaml:"cadence"`
	RefreshSeconds int `yaml:"refresh_seconds"`
	Heartbeat      struct {
		MaxPerSecond int `yaml:"max_per_second"`
	} `yaml:"heartbeat"`
	Limits struct {
		MaxInflightTasksDefault int `yaml:"max_inflight_tasks_default"`
	} `yaml:"limits"`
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
