package domain

import (
	"testing"
	"time"
)

func TestTheFiltersSelectByEveryField(t *testing.T) {
	a := Activation{Namespace: "ns1", Function: "fn1", Status: "error", StartMS: 2000}
	for _, c := range []struct {
		f    ActivationFilter
		want bool
	}{
		{ActivationFilter{}, true},
		{ActivationFilter{Namespace: "ns1", Function: "fn1", Status: "error", SinceMS: 2000, UntilMS: 2001}, true},
		{ActivationFilter{Namespace: "ns2"}, false},
		{ActivationFilter{Function: "fn2"}, false},
		{ActivationFilter{Status: "success"}, false},
		{ActivationFilter{SinceMS: 2001}, false},
		{ActivationFilter{UntilMS: 2000}, false},
	} {
		if got := c.f.Selects(a); got != c.want {
			t.Errorf("%+v selects %v, want %v", c.f, got, c.want)
		}
	}
	e := AuditEvent{Actor: "ana", Action: "function.publish", Timestamp: time.UnixMilli(5000)}
	for _, c := range []struct {
		f    AuditFilter
		want bool
	}{
		{AuditFilter{}, true},
		{AuditFilter{Actor: "ana", Action: "function.publish", SinceMS: 5000}, true},
		{AuditFilter{Actor: "bia"}, false},
		{AuditFilter{Action: "function.delete"}, false},
		{AuditFilter{SinceMS: 5001}, false},
	} {
		if got := c.f.Selects(e); got != c.want {
			t.Errorf("%+v selects %v, want %v", c.f, got, c.want)
		}
	}
}
