package observability

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// The stages of an invocation are timed, each once with all its time,
// whether it was timed here or measured elsewhere; the stages it did not
// reach are not.
func TestTheStagesOfAnInvocationAreTimed(t *testing.T) {
	m := NewMetrics()
	stages := NewStages(m, nil)
	ctx, inv := stages.Begin(context.Background(), domain.InvocationRequest{Tenant: "acme-dev"})
	for range 2 {
		_, end := inv.Stage(ctx, StageAdmission)
		end(nil)
	}
	inv.Add(StageHandOver, 300*time.Microsecond)
	inv.Add(StageCompile, 2*time.Millisecond)
	inv.Add(StageCompile, 2*time.Millisecond)
	inv.End(nil)
	exposition := scrape(t, m)
	wantLines(t, exposition,
		`cs_invocation_stage_seconds_count{stage="admission"} 1`,
		`cs_invocation_stage_seconds_bucket{stage="admission",le="0.00025"} 1`,
		`cs_invocation_stage_seconds_bucket{stage="handover",le="0.00025"} 0`,
		`cs_invocation_stage_seconds_bucket{stage="handover",le="0.0005"} 1`,
		`cs_invocation_stage_seconds_bucket{stage="compile",le="0.003"} 0`,
		`cs_invocation_stage_seconds_bucket{stage="compile",le="0.004"} 1`,
	)
	if strings.Contains(exposition, `stage="execute"`) || strings.Contains(exposition, `stage="record"`) {
		t.Fatalf("stages the invocation did not reach were timed:\n%s", grep(exposition, "cs_invocation_stage_seconds_count"))
	}

	// Without metrics, nothing is timed, and nothing fails.
	_, none := NewStages(nil, nil).Begin(ctx, domain.InvocationRequest{})
	_, end := none.Stage(ctx, StageResolve)
	end(nil)
	none.Add(StageExecute, time.Second)
	none.End(nil)
}
