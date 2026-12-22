package cli

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/sous/api"
)

// samplingText says which activations a sampling policy keeps in full:
// always, for none, head 10/min, tail errors,slow>=250ms or probabilistic
// 0.05. The mode is read as the invoker reads it, in any case and with
// spaces around it.
func samplingText(p *api.SamplingPolicy) string {
	if p == nil {
		return api.SamplingAlways
	}
	switch mode := strings.ToLower(strings.TrimSpace(p.Mode)); mode {
	case "", api.SamplingAlways:
		return api.SamplingAlways
	case api.SamplingHead:
		return fmt.Sprintf("%s %d/min", mode, p.HeadPerMinute)
	case api.SamplingTail:
		var rules []string
		if p.TailOnError {
			rules = append(rules, "errors")
		}
		if p.TailOnSlowMs > 0 {
			rules = append(rules, fmt.Sprintf("slow>=%dms", p.TailOnSlowMs))
		}
		return strings.TrimSpace(mode + " " + list(rules))
	case api.SamplingProbabilistic:
		return mode + " " + strconv.FormatFloat(p.Probability, 'g', -1, 64)
	default:
		return mode
	}
}
