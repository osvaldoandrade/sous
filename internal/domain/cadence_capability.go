package domain

import (
	"fmt"
	"strings"
)

// MaxCadenceDomains is how many domains capabilities.cadence.domains may
// list.
const MaxCadenceDomains = 64

// maxCadenceDomainLength bounds the name of a domain in the manifest.
const maxCadenceDomainLength = 256

// ManifestCadenceCaps are the Cadence domains whose workflows a function may
// start and talk to: start, signal, query, cancel, terminate and describe
// them, and read their results (cs.cadence.startWorkflow and the calls
// beside it). Each must be a domain of the function's tenant
// (CadenceDomains): the control plane checks it at publish, and the invoker
// at every call, since an operator may take a domain from a tenant later.
type ManifestCadenceCaps struct {
	Domains []string `json:"domains"`
}

// validate reports the first rule c breaks: the list is required, holds at
// most MaxCadenceDomains names, and none of them is blank or longer than
// maxCadenceDomainLength.
func (c *ManifestCadenceCaps) validate() error {
	if c.Domains == nil {
		return fmt.Errorf("cadence domains are required")
	}
	if len(c.Domains) > MaxCadenceDomains {
		return fmt.Errorf("cadence domains exceed limit")
	}
	for _, name := range c.Domains {
		if strings.TrimSpace(name) == "" || len(name) > maxCadenceDomainLength {
			return fmt.Errorf("cadence domain %q is not the name of a domain", name)
		}
	}
	return nil
}

// Allows reports whether a function whose manifest grants c may act on the
// workflows of cadenceDomain. A nil c allows none.
func (c *ManifestCadenceCaps) Allows(cadenceDomain string) bool {
	if c == nil {
		return false
	}
	for _, listed := range c.Domains {
		if listed == cadenceDomain {
			return true
		}
	}
	return false
}
