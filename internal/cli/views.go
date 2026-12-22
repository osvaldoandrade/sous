package cli

import (
	"cmp"
	"encoding/base64"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cli/output"
)

// The views of the values cs prints: the columns of their tables, and the
// lines "name: value" of one of them as text.

type column[T any] = output.Column[T]

func num(n int64) string {
	if n == 0 {
		return ""
	}
	return strconv.FormatInt(n, 10)
}

func refText(r api.FunctionRef) string {
	switch {
	case r.Version > 0:
		return r.Function + "@" + strconv.FormatInt(r.Version, 10)
	case r.Alias != "":
		return r.Function + "@" + r.Alias
	default:
		return r.Function
	}
}

func list(items []string) string { return strings.Join(items, ",") }

func functionView() output.View[api.Function] {
	return output.View[api.Function]{Columns: []column[api.Function]{
		{Name: "name", Value: func(f api.Function) string { return f.Name }},
		{Name: "runtime", Value: func(f api.Function) string { return f.Runtime }},
		{Name: "namespace", Value: func(f api.Function) string { return f.Namespace }},
		{Name: "created", Value: func(f api.Function) string { return output.Millis(f.CreatedAtMS) }},
		{Name: "deleting", Value: func(f api.Function) string {
			if f.DeletedAtMS == nil {
				return ""
			}
			return output.Millis(*f.DeletedAtMS)
		}},
	}}
}

func functionDetailView() output.View[api.FunctionDetail] {
	return output.View[api.FunctionDetail]{Columns: []column[api.FunctionDetail]{
		{Name: "name", Value: func(d api.FunctionDetail) string { return d.Function.Name }},
		{Name: "runtime", Value: func(d api.FunctionDetail) string { return d.Function.Runtime }},
		{Name: "namespace", Value: func(d api.FunctionDetail) string { return d.Function.Namespace }},
		{Name: "created", Value: func(d api.FunctionDetail) string { return output.Millis(d.Function.CreatedAtMS) }},
		{Name: "latest version", Value: func(d api.FunctionDetail) string {
			if d.LatestVersion == nil {
				return ""
			}
			return num(d.LatestVersion.Version)
		}},
		{Name: "aliases", Value: func(d api.FunctionDetail) string {
			out := make([]string, 0, len(d.Aliases))
			for _, a := range d.Aliases {
				out = append(out, a.Alias+"="+num(a.Version))
			}
			return list(out)
		}},
		// The sampling of the latest version.
		{Name: "sampling", Value: func(d api.FunctionDetail) string {
			if d.LatestVersion == nil {
				return ""
			}
			return samplingText(d.LatestVersion.Config.Sampling)
		}},
	}}
}

func versionView() output.View[api.Version] {
	return output.View[api.Version]{Columns: []column[api.Version]{
		{Name: "version", Value: func(v api.Version) string { return num(v.Version) }},
		{Name: "published", Value: func(v api.Version) string { return output.Millis(v.PublishedAtMS) }},
		{Name: "sha256", Value: func(v api.Version) string { return v.SHA256 }},
		{Name: "timeout", Value: func(v api.Version) string { return output.Duration(int64(v.Config.TimeoutMS)) }},
		{Name: "memory mb", Value: func(v api.Version) string { return num(int64(v.Config.MemoryMB)) }},
		// A version that names no durability has the default.
		{Name: "durability", Value: func(v api.Version) string { return cmp.Or(v.Config.Durability, api.DurabilitySync) }},
		{Name: "sampling", Value: func(v api.Version) string { return samplingText(v.Config.Sampling) }},
		{Name: "signed by", Value: func(v api.Version) string {
			if v.Signature == nil {
				return ""
			}
			return v.Signature.KID
		}},
	}}
}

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

func aliasView() output.View[api.Alias] {
	return output.View[api.Alias]{Columns: []column[api.Alias]{
		{Name: "alias", Value: func(a api.Alias) string { return a.Alias }},
		{Name: "version", Value: func(a api.Alias) string { return num(a.Version) }},
		{Name: "updated", Value: func(a api.Alias) string { return output.Millis(a.UpdatedAtMS) }},
	}}
}

// invokeResultView prints, as text, what the function answered: the status
// line, its headers and its body.
func invokeResultView() output.View[api.InvokeResult] {
	return output.View[api.InvokeResult]{
		Columns: []column[api.InvokeResult]{
			{Name: "activation", Value: func(r api.InvokeResult) string { return r.ActivationID }},
			{Name: "status", Value: func(r api.InvokeResult) string { return r.Status }},
			{Name: "duration", Value: func(r api.InvokeResult) string { return output.Duration(r.DurationMS) }},
			{Name: "status code", Value: func(r api.InvokeResult) string {
				if r.Result == nil {
					return ""
				}
				return strconv.Itoa(r.Result.StatusCode)
			}},
			{Name: "error", Value: func(r api.InvokeResult) string { return errorText(r.Error) }},
		},
		Text: func(w io.Writer, r api.InvokeResult) error {
			_, err := fmt.Fprintf(w, "activation %s: %s in %s\n", r.ActivationID, r.Status, output.Duration(r.DurationMS))
			if err == nil && r.Error != nil {
				_, err = fmt.Fprintf(w, "error: %s\n", errorText(r.Error))
			}
			if err == nil && r.Result != nil {
				err = writeResponse(w, r.Result)
			}
			return err
		},
	}
}

// writeResponse prints what a function answered: its status code, its
// headers sorted, a blank line and its body, decoded from base64.
func writeResponse(w io.Writer, res *api.FunctionResponse) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%d\n", res.StatusCode)
	names := make([]string, 0, len(res.Headers))
	for name := range res.Headers {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		fmt.Fprintf(&b, "%s: %s\n", name, res.Headers[name])
	}
	body := res.Body
	if res.IsBase64Encoded {
		if raw, err := base64.StdEncoding.DecodeString(body); err == nil {
			body = string(raw)
		}
	}
	if body != "" {
		b.WriteString("\n" + body)
		if !strings.HasSuffix(body, "\n") {
			b.WriteString("\n")
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func errorText(e *api.InvocationError) string {
	if e == nil {
		return ""
	}
	return strings.TrimPrefix(e.Type+": "+e.Message, ": ")
}

func invokeQueuedView() output.View[api.InvokeQueued] {
	return output.View[api.InvokeQueued]{Columns: []column[api.InvokeQueued]{
		{Name: "activation", Value: func(q api.InvokeQueued) string { return q.ActivationID }},
		{Name: "status", Value: func(q api.InvokeQueued) string { return q.Status }},
	}}
}

func activationView() output.View[api.Activation] {
	return output.View[api.Activation]{Columns: []column[api.Activation]{
		{Name: "activation", Value: func(a api.Activation) string { return a.ActivationID }},
		{Name: "function", Value: func(a api.Activation) string { return refText(a.Ref) }},
		{Name: "version", Value: func(a api.Activation) string { return num(a.ResolvedVersion) }},
		{Name: "trigger", Value: func(a api.Activation) string { return a.Trigger.Type }},
		{Name: "status", Value: func(a api.Activation) string { return a.Status }},
		{Name: "started", Value: func(a api.Activation) string { return output.Millis(a.StartMS) }},
		{Name: "duration", Value: func(a api.Activation) string {
			if a.DurationMS == 0 {
				return ""
			}
			return output.Duration(a.DurationMS)
		}},
		{Name: "error", Value: func(a api.Activation) string { return errorText(a.Error) }},
	}}
}

// activationTreeView prints the tree as text with one activation a line,
// indented under the one that triggered it.
func activationTreeView() output.View[api.ActivationTree] {
	return output.View[api.ActivationTree]{
		Columns: []column[api.ActivationTree]{
			{Name: "activation", Value: func(t api.ActivationTree) string { return t.ActivationID }},
			{Name: "nodes", Value: func(t api.ActivationTree) string { return strconv.Itoa(countNodes(t.Tree)) }},
			{Name: "truncated", Value: func(t api.ActivationTree) string { return strconv.FormatBool(t.Truncated) }},
		},
		Text: func(w io.Writer, t api.ActivationTree) error {
			var b strings.Builder
			writeNode(&b, t.Tree, "")
			if t.Truncated {
				fmt.Fprintf(&b, "(cut at a depth of %d or %d activations)\n", t.MaxDepth, t.MaxNodes)
			}
			_, err := io.WriteString(w, b.String())
			return err
		},
	}
}

func countNodes(n *api.ActivationTreeNode) int {
	if n == nil {
		return 0
	}
	count := 1
	for _, c := range n.Children {
		count += countNodes(c)
	}
	return count
}

func writeNode(b *strings.Builder, n *api.ActivationTreeNode, indent string) {
	if n == nil {
		return
	}
	line := indent + n.ActivationID
	if n.Function != "" {
		line += " " + n.Function
		if n.Version > 0 {
			line += "@" + strconv.FormatInt(n.Version, 10)
		}
	}
	for _, part := range []string{n.TriggerType, n.Status} {
		if part != "" {
			line += " " + part
		}
	}
	if n.DurationMS > 0 {
		line += " " + output.Duration(n.DurationMS)
	}
	b.WriteString(line + "\n")
	for _, c := range n.Children {
		writeNode(b, c, indent+"  ")
	}
}

func scheduleView() output.View[api.Schedule] {
	return output.View[api.Schedule]{Columns: []column[api.Schedule]{
		{Name: "name", Value: func(s api.Schedule) string { return s.Name }},
		{Name: "function", Value: func(s api.Schedule) string { return refText(s.Ref) }},
		{Name: "when", Value: func(s api.Schedule) string {
			if s.Cron != "" {
				when := s.Cron
				if s.TZ != "" {
					when += " " + s.TZ
				}
				return when
			}
			return "every " + strconv.Itoa(s.EverySeconds) + "s"
		}},
		{Name: "overlap", Value: func(s api.Schedule) string { return s.OverlapPolicy }},
		{Name: "enabled", Value: func(s api.Schedule) string { return strconv.FormatBool(s.Enabled) }},
		{Name: "created", Value: func(s api.Schedule) string { return output.Millis(s.CreatedAtMS) }},
	}}
}

func workerView() output.View[api.WorkerBinding] {
	return output.View[api.WorkerBinding]{Columns: []column[api.WorkerBinding]{
		{Name: "name", Value: func(w api.WorkerBinding) string { return w.Name }},
		{Name: "kind", Value: func(w api.WorkerBinding) string {
			if w.Kind == "" {
				return "activity"
			}
			return w.Kind
		}},
		{Name: "domain", Value: func(w api.WorkerBinding) string { return w.Domain }},
		{Name: "tasklist", Value: func(w api.WorkerBinding) string { return w.Tasklist }},
		{Name: "activities", Value: func(w api.WorkerBinding) string {
			out := make([]string, 0, len(w.ActivityMap))
			for name, ref := range w.ActivityMap {
				out = append(out, name+"="+refText(ref))
			}
			sort.Strings(out)
			return list(out)
		}},
		{Name: "enabled", Value: func(w api.WorkerBinding) string { return strconv.FormatBool(w.Enabled) }},
	}}
}

func subscriptionView() output.View[api.Subscription] {
	return output.View[api.Subscription]{Columns: []column[api.Subscription]{
		{Name: "name", Value: func(s api.Subscription) string { return s.Name }},
		{Name: "topic", Value: func(s api.Subscription) string { return s.Topic }},
		{Name: "function", Value: func(s api.Subscription) string { return refText(s.Ref) }},
		{Name: "mode", Value: func(s api.Subscription) string { return s.Mode }},
		{Name: "filter", Value: func(s api.Subscription) string { return s.Filter }},
		{Name: "enabled", Value: func(s api.Subscription) string { return strconv.FormatBool(s.Enabled) }},
	}}
}

func egressView() output.View[api.AppliedEgressPolicy] {
	return output.View[api.AppliedEgressPolicy]{Columns: []column[api.AppliedEgressPolicy]{
		{Name: "configured", Value: func(p api.AppliedEgressPolicy) string { return strconv.FormatBool(p.Configured) }},
		{Name: "default deny", Value: func(p api.AppliedEgressPolicy) string { return strconv.FormatBool(p.DefaultDeny) }},
		{Name: "allowed hosts", Value: func(p api.AppliedEgressPolicy) string { return list(p.AllowedHosts) }},
		{Name: "allowed cidrs", Value: func(p api.AppliedEgressPolicy) string { return list(p.AllowedCIDRs) }},
		{Name: "denied hosts", Value: func(p api.AppliedEgressPolicy) string { return list(p.DeniedHosts) }},
		{Name: "updated", Value: func(p api.AppliedEgressPolicy) string { return output.Millis(p.UpdatedAtMS) }},
	}}
}

func auditView() output.View[api.AuditEvent] {
	return output.View[api.AuditEvent]{Columns: []column[api.AuditEvent]{
		{Name: "time", Value: func(e api.AuditEvent) string { return e.Timestamp.UTC().Format("2006-01-02T15:04:05Z") }},
		{Name: "actor", Value: func(e api.AuditEvent) string { return e.Actor }},
		{Name: "action", Value: func(e api.AuditEvent) string { return e.Action }},
		{Name: "resource", Value: func(e api.AuditEvent) string { return e.Resource }},
		{Name: "outcome", Value: func(e api.AuditEvent) string { return e.Outcome }},
	}}
}

func signingKeyView() output.View[api.SigningKey] {
	return output.View[api.SigningKey]{Columns: []column[api.SigningKey]{
		{Name: "kid", Value: func(k api.SigningKey) string { return k.KID }},
		{Name: "algorithm", Value: func(k api.SigningKey) string { return k.Algorithm }},
		{Name: "public key", Value: func(k api.SigningKey) string { return base64.StdEncoding.EncodeToString(k.PublicKey) }},
		{Name: "created", Value: func(k api.SigningKey) string { return output.Millis(k.CreatedAtMS) }},
		{Name: "revoked", Value: func(k api.SigningKey) string { return output.Millis(k.RevokedAtMS) }},
	}}
}

func namespaceView() output.View[api.Namespace] {
	return output.View[api.Namespace]{Columns: []column[api.Namespace]{
		{Name: "name", Value: func(n api.Namespace) string { return n.Name }},
	}}
}

func infoView() output.View[api.Info] {
	return output.View[api.Info]{Columns: []column[api.Info]{
		{Name: "version", Value: func(i api.Info) string { return i.Version }},
		{Name: "api", Value: func(i api.Info) string { return i.APIVersion }},
		{Name: "runtimes", Value: func(i api.Info) string { return list(i.Features.Runtimes) }},
		{Name: "cadence", Value: func(i api.Info) string { return strconv.FormatBool(i.Features.Cadence) }},
		{Name: "signing required", Value: func(i api.Info) string { return strconv.FormatBool(i.Features.SigningRequired) }},
		{Name: "max bundle bytes", Value: func(i api.Info) string { return strconv.Itoa(i.Limits.MaxBundleBytes) }},
		{Name: "max timeout", Value: func(i api.Info) string { return output.Duration(int64(i.Limits.MaxTimeoutMS)) }},
		{Name: "max memory mb", Value: func(i api.Info) string { return strconv.Itoa(i.Limits.MaxMemoryMB) }},
	}}
}

// logEntryView prints a line of a log as it was logged.
func logEntryView() output.View[api.LogEntry] {
	return output.View[api.LogEntry]{
		Columns: []column[api.LogEntry]{
			{Name: "offset", Value: func(e api.LogEntry) string { return strconv.FormatInt(e.Offset, 10) }},
			{Name: "line", Value: func(e api.LogEntry) string { return e.Line }},
		},
		Text: func(w io.Writer, e api.LogEntry) error {
			_, err := io.WriteString(w, strings.TrimSuffix(e.Line, "\n")+"\n")
			return err
		},
	}
}
