// Package helm holds the test of the chart, which renders it with helm.
package helm

import (
	"bytes"
	"errors"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type object struct {
	Kind     string
	Metadata struct{ Name string }
	Spec     struct {
		PolicyTypes []string `yaml:"policyTypes"`
		Ingress     []struct {
			From  []any
			Ports []struct{ Port int }
		}
		Template struct {
			Spec struct {
				Containers []struct {
					Ports []struct {
						ContainerPort int `yaml:"containerPort"`
						Name          string
					}
				}
			}
		}
	}
}

// render renders the chart with the values, a YAML document, over its own.
func render(t *testing.T, values string) ([]object, error) {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	cmd := exec.CommandContext(t.Context(), "helm", "template", "sous", "code-sous", "--values", "-")
	cmd.Stdin = strings.NewReader(values)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, errors.New(stderr.String())
	}
	var objects []object
	for dec := yaml.NewDecoder(bytes.NewReader(out)); ; {
		var o object
		if err := dec.Decode(&o); errors.Is(err, io.EOF) {
			return objects, nil
		} else if err != nil {
			t.Fatalf("the chart renders YAML that does not parse: %v", err)
		}
		objects = append(objects, o)
	}
}

func named(objects []object, kind string) map[string]object {
	out := map[string]object{}
	for _, o := range objects {
		if o.Kind == kind {
			out[o.Metadata.Name] = o
		}
	}
	return out
}

const metricsConfig = "config: |\n  server:\n    metrics:\n      addr: \":9090\"\n"

// networkPolicy.mode chooses the policies; the chart renders the one that
// allows all traffic beside no other.
func TestTheNetworkPolicyMode(t *testing.T) {
	for values, want := range map[string][]string{
		"{}":                                {"code-sous-default"},
		"networkPolicy: {mode: none}":       {},
		"networkPolicy: {mode: restricted}": {"cs-control", "cs-http-gateway", "cs-invoker-pool"},
		"{networkPolicy: {mode: restricted}, replicas: {cadencePoller: 1}}": {"cs-cadence-poller", "cs-control", "cs-http-gateway", "cs-invoker-pool"},
	} {
		objects, err := render(t, values)
		if err != nil {
			t.Fatal(err)
		}
		got := []string{}
		for name := range named(objects, "NetworkPolicy") {
			got = append(got, name)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("with %s the policies are %v, want %v", values, got, want)
		}
	}
	if _, err := render(t, "networkPolicy: {mode: closed}"); err == nil || !strings.Contains(err.Error(), "networkPolicy.mode") {
		t.Errorf("an unknown mode renders with %v", err)
	}
}

// With restricted, a port takes calls only from the peers named for it, and
// one that names none from nobody: a rule without peers would allow everyone.
func TestTheRestrictedPoliciesAllowOnlyThePeersNamed(t *testing.T) {
	const peers = `
networkPolicy:
  mode: restricted
  from:
    httpGateway: [{namespaceSelector: {matchLabels: {role: ingress}}}]
    metrics: [{namespaceSelector: {matchLabels: {role: monitoring}}}]
`
	for name, tc := range map[string]struct {
		values string
		want   map[string][]int
	}{
		"no peers":                    {"networkPolicy: {mode: restricted}", map[string][]int{"cs-control": nil, "cs-http-gateway": nil, "cs-invoker-pool": {8082}}},
		"metrics on the port of each": {peers, map[string][]int{"cs-control": {8080}, "cs-http-gateway": {8081, 8081}, "cs-invoker-pool": {8082, 8082}}},
		"metrics on their own port":   {peers + metricsConfig, map[string][]int{"cs-control": {9090}, "cs-http-gateway": {8081, 9090}, "cs-invoker-pool": {8082, 9090}}},
	} {
		t.Run(name, func(t *testing.T) {
			objects, err := render(t, tc.values)
			if err != nil {
				t.Fatal(err)
			}
			policies := named(objects, "NetworkPolicy")
			for pod, want := range tc.want {
				policy := policies[pod]
				if !slices.Equal(policy.Spec.PolicyTypes, []string{"Ingress"}) {
					t.Errorf("the policy of %s is of %v", pod, policy.Spec.PolicyTypes)
				}
				var got []int
				for _, rule := range policy.Spec.Ingress {
					if len(rule.From) == 0 || len(rule.Ports) != 1 {
						t.Errorf("a rule of %s allows everyone, or not one port: %+v", pod, rule)
						continue
					}
					got = append(got, rule.Ports[0].Port)
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s takes calls on %v, want %v", pod, got, want)
				}
			}
		})
	}
}

// The port of server.metrics.addr is named on every pod.
func TestThePodsNameThePortOfTheMetrics(t *testing.T) {
	for values, want := range map[string]int{"{}": 0, metricsConfig: 9090} {
		objects, err := render(t, values)
		if err != nil {
			t.Fatal(err)
		}
		for name, d := range named(objects, "Deployment") {
			got := 0
			for _, port := range d.Spec.Template.Spec.Containers[0].Ports {
				if port.Name == "metrics" {
					got = port.ContainerPort
				}
			}
			if got != want {
				t.Errorf("the port of the metrics of %s is %d, want %d", name, got, want)
			}
		}
	}
}
