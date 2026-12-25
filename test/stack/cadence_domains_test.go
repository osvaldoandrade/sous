//go:build stack && cadence

package stack

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
	"github.com/osvaldoandrade/sous/internal/config"
)

// Cadence keeps nothing apart but its domains: whoever names a domain and a
// task list takes their tasks. So a tenant binds only the domains the
// configuration gives it (cs_cadence_poller.tenant_domains). The stack gives
// the domain of the tests, sous-test, to the tenant that runs functions, and
// a domain of its own to the admin tenant. The admin tenant may not bind
// sous-test, by a create or by an update; the tenant that owns it binds it,
// and its binding runs the activities of the domain.
func TestCadenceBindsOnlyTheDomainsOfTheTenant(t *testing.T) {
	cfg, err := config.Load(stackEnv(t, "SOUS_STACK_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	domains := cfg.CSCadencePoller.TenantDomains
	owner, adminTenant := stackEnv(t, "SOUS_STACK_TENANT"), stackEnv(t, "SOUS_STACK_ADMIN_TENANT")
	if !domains.Owns(owner, testDomain) || len(domains[adminTenant]) == 0 {
		t.Fatalf("the configuration of the stack gives the domains %v: it should give %s to %s and a domain to %s (hack/stack/stack.sh config)", domains, testDomain, owner, adminTenant)
	}
	in := install(t, withCadence)
	c := newCadenceTest(t)

	admin := *in
	admin.asAdmin()
	const workers = "/namespaces/default/cadence/workers"
	binding := func(name, cadenceDomain string, enabled bool) map[string]any {
		return map[string]any{
			"name": name, "domain": cadenceDomain, "tasklist": name, "worker_id": name, "enabled": enabled,
			"activity_map": map[string]any{"Echo": map[string]any{"function": "echo", "alias": "prod"}},
		}
	}
	refused := func(what, method, path string, body map[string]any) {
		t.Helper()
		status, _, answer := admin.request(method, admin.control+"/v1/tenants/"+admin.tenant+path, body, nil)
		var refusal struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(answer, &refusal)
		if status != http.StatusForbidden || refusal.Error.Code != "CS_AUTHZ_DENIED" ||
			!strings.Contains(refusal.Error.Message, `"`+testDomain+`"`) || !strings.Contains(refusal.Error.Message, "cs_cadence_poller.tenant_domains") {
			t.Fatalf("%s: %d %s, want 403 CS_AUTHZ_DENIED naming %s and cs_cadence_poller.tenant_domains", what, status, answer, testDomain)
		}
	}

	taker := unique("w-taker")
	admin.deleteLater(workers + "/" + taker)
	refused("the admin tenant binds "+testDomain, http.MethodPost, workers, binding(taker, testDomain, true))
	admin.api(http.StatusNotFound, http.MethodGet, workers+"/"+taker, nil, nil)

	// A binding of its own domain, paused so that no poller reaches for a
	// domain Cadence does not have, is the admin tenant's to keep, and not to
	// move to sous-test.
	own := unique("w-own")
	admin.deleteLater(workers + "/" + own)
	admin.api(http.StatusCreated, http.MethodPost, workers, binding(own, domains[adminTenant][0], false), nil)
	refused("the admin tenant moves its binding to "+testDomain, http.MethodPut, workers+"/"+own, binding(own, testDomain, true))
	var kept struct {
		Domain  string `json:"domain"`
		Enabled bool   `json:"enabled"`
	}
	admin.api(http.StatusOK, http.MethodGet, workers+"/"+own, nil, &kept)
	if kept.Domain != domains[adminTenant][0] || kept.Enabled {
		t.Fatalf("after the refused update the binding of the admin tenant is %+v", kept)
	}

	// The tenant that owns sous-test binds it, and its binding runs the
	// activity a workflow of the domain schedules.
	function, acts, decider := unique("cad-echo"), unique("acts"), unique("decide")
	in.publishCadence(function, echoActivity, "", 10_000)
	in.bind(unique("w-echo"), acts, "activity", map[string]string{"Echo": function})
	run := c.start("EchoFlow", decider, nil)
	c.decide(decider, func([]*apiv1.HistoryEvent) []*apiv1.Decision {
		return []*apiv1.Decision{scheduleActivity("a1", "Echo", acts, map[string]string{"greeting": "hello"}, activityOptions{})}
	})
	c.decide(decider, func([]*apiv1.HistoryEvent) []*apiv1.Decision { return []*apiv1.Decision{completeWorkflow()} })
	done, ok := outcomes(c.awaitClosed(run))["a1"]
	if !ok || done.name != "ActivityTaskCompleted" {
		t.Fatalf("the activity of the binding of %s ended as %+v", owner, done)
	}
	if status, body := response(t, done.event); status != http.StatusOK || !strings.Contains(body, `"trigger":"cadence"`) {
		t.Fatalf("the function answered %d %s", status, body)
	}
}
