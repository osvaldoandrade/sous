package control

import (
	"context"
	"net/http"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// goldenListCases are the answers of the lists and of the reads of one
// record that the lists brought, kept as the other golden answers are.
func goldenListCases() []goldenCase {
	listed := goldenActivation()
	listed.Result = nil // as the storage lists it
	return []goldenCase{
		{name: "list-namespaces", method: http.MethodGet, path: "/v1/tenants/t_abc123/namespaces?limit=2", store: &testutil.FakePersistence{
			ListNamespacesFn: func(context.Context, string, string, int) ([]string, string, error) {
				return []string{"billing", "ns1"}, "ns1", nil
			},
		}},
		{name: "list-functions", method: http.MethodGet, path: goldenNS + "/functions", store: &testutil.FakePersistence{
			ListFunctionsFn: func(context.Context, string, string, string, int) ([]domain.Function, string, error) {
				return []domain.Function{goldenFunction()}, "", nil
			},
		}},
		{name: "list-functions-empty", method: http.MethodGet, path: goldenNS + "/functions", store: &testutil.FakePersistence{}},
		{name: "list-functions-bad-cursor", method: http.MethodGet, path: goldenNS + "/functions?cursor=nope", store: &testutil.FakePersistence{}},
		{name: "list-versions", method: http.MethodGet, path: goldenNS + "/functions/fn1/versions?limit=1", store: &testutil.FakePersistence{
			ListVersionsFn: func(context.Context, string, string, string, string, int) ([]domain.Version, string, error) {
				return []domain.Version{goldenVersion()}, "version/00000000000000000004", nil
			},
		}},
		{name: "get-version", method: http.MethodGet, path: goldenNS + "/functions/fn1/versions/4", store: &testutil.FakePersistence{
			GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
				return goldenVersion(), nil
			},
		}},
		{name: "get-alias", method: http.MethodGet, path: goldenNS + "/functions/fn1/aliases/prod", store: &testutil.FakePersistence{
			GetAliasFn: func(context.Context, string, string, string, string) (domain.Alias, error) {
				return goldenAliases()[0], nil
			},
		}},
		{name: "delete-alias", method: http.MethodDelete, path: goldenNS + "/functions/fn1/aliases/prod", store: &testutil.FakePersistence{}},
		{name: "list-schedules", method: http.MethodGet, path: goldenNS + "/schedules", store: &testutil.FakePersistence{
			ListSchedulesFn: func(context.Context, string, string, string, int) ([]domain.Schedule, string, error) {
				return []domain.Schedule{goldenSchedule()}, "", nil
			},
		}},
		{name: "get-schedule", method: http.MethodGet, path: goldenNS + "/schedules/nightly", store: &testutil.FakePersistence{
			GetScheduleFn: func(context.Context, string, string, string) (domain.Schedule, error) { return goldenSchedule(), nil },
		}},
		{
			name: "update-schedule", method: http.MethodPut, path: goldenNS + "/schedules/nightly",
			body: `{"every_seconds":30,"overlap_policy":"queue","ref":{"function":"fn2","version":4},"payload":{"n":2},"jitter_ms":250}`,
			store: &testutil.FakePersistence{
				GetScheduleFn: func(context.Context, string, string, string) (domain.Schedule, error) { return goldenSchedule(), nil },
			},
		},
		{name: "list-activations", method: http.MethodGet, path: "/v1/tenants/t_abc123/activations?namespace=ns1&function=fn1&status=error", store: &testutil.FakePersistence{
			ListActivationsFn: func(context.Context, string, domain.ActivationFilter, string, int) ([]domain.Activation, string, error) {
				return []domain.Activation{listed}, "09223370336854774807/act_1", nil
			},
		}},
	}
}

func goldenSchedule() domain.Schedule {
	return domain.Schedule{
		Tenant: "t_abc123", Namespace: "ns1", Name: "nightly", OverlapPolicy: "skip", Ref: domain.Ref{Function: "fn1", Alias: "prod"},
		Payload: map[string]any{"n": 1}, Enabled: true, CreatedAtMS: 1700000000400, Kind: "cron", Cron: "0 3 * * *", TZ: "UTC",
	}
}
