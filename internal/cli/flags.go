package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// positional checks the positional arguments of a command: names are their
// names, and the last optional ones are in brackets, as in "[<dir>]".
func positional(names ...string) cobra.PositionalArgs {
	required := 0
	for _, n := range names {
		if !strings.HasPrefix(n, "[") {
			required++
		}
	}
	return func(cmd *cobra.Command, args []string) error {
		if len(args) >= required && len(args) <= len(names) {
			return nil
		}
		usage := strings.TrimSpace(cmd.CommandPath() + " " + strings.Join(names, " "))
		switch {
		case len(args) > len(names) && len(names) == 0:
			return failure.Usage(fmt.Sprintf("%s takes no arguments, got %q", cmd.CommandPath(), args[0]), "run "+cmd.CommandPath()+" --help")
		case len(args) > len(names):
			return failure.Usage(fmt.Sprintf("too many arguments: usage: %s", usage), "run "+cmd.CommandPath()+" --help")
		default:
			return failure.Usage(fmt.Sprintf("%s is missing: usage: %s", names[len(args)], usage), "run "+cmd.CommandPath()+" --help")
		}
	}
}

// parseRef reads <function>@<alias> or <function>@<version>.
func parseRef(s string) (api.FunctionRef, error) {
	name, ref, ok := strings.Cut(s, "@")
	if !ok || name == "" || ref == "" || strings.Contains(ref, "@") {
		return api.FunctionRef{}, failure.Usage(fmt.Sprintf("%q names no version of a function", s),
			"write <function>@<alias> or <function>@<version>, such as hello@prod or hello@3")
	}
	out := api.FunctionRef{Function: name}
	if v, err := strconv.ParseInt(ref, 10, 64); err == nil {
		if v <= 0 {
			return out, failure.Usagef("%q: a version is a number from 1", s)
		}
		out.Version = v
	} else {
		out.Alias = ref
	}
	return out, nil
}

// parseVersion reads a version number.
func parseVersion(s string) (int64, error) {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 {
		return 0, failure.Usagef("%q is not a version: a version is a number from 1", s)
	}
	return v, nil
}

// parseEnv reads the NAME=VALUE pairs of --env.
func parseEnv(pairs []string) (map[string]string, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		name, value, ok := strings.Cut(pair, "=")
		if !ok || name == "" {
			return nil, failure.Usagef("--env %q: write NAME=VALUE", pair)
		}
		out[name] = value
	}
	return out, nil
}

// runtimeName returns the runtime that --runtime names, as manifests name
// it: js, python and wasm are cs-js, cs-python and cs-wasm.
func runtimeName(s string) (string, error) {
	switch s {
	case "js", "javascript", domain.RuntimeCSJS:
		return domain.RuntimeCSJS, nil
	case "python", domain.RuntimeCSPython:
		return domain.RuntimeCSPython, nil
	case "wasm", domain.RuntimeCSWASM:
		return domain.RuntimeCSWASM, nil
	default:
		return "", failure.Usagef("unknown runtime %q: use js, python or wasm", s)
	}
}

// runtimeFlags are the values --runtime takes, for its help and completion.
func runtimeFlags() []string { return []string{"js", "python", "wasm"} }

// secondsValue is a flag of a number of seconds, given as a number, such as
// 30, or as a duration, such as 30s or 5m.
type secondsValue struct{ n *int }

func (s secondsValue) String() string {
	if s.n == nil || *s.n == 0 {
		return ""
	}
	return strconv.Itoa(*s.n) + "s"
}

func (s secondsValue) Set(v string) error {
	if n, err := strconv.Atoi(v); err == nil && n >= 0 {
		*s.n = n
		return nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 || d%time.Second != 0 {
		return fmt.Errorf("%q is not a number of seconds, such as 30 or 5m", v)
	}
	*s.n = int(d / time.Second)
	return nil
}

func (secondsValue) Type() string { return "seconds" }

// timeValue is a flag of a moment, given as a time in RFC 3339, such as
// 2026-12-21T10:00:00Z, or as a duration before now, such as 15m. It holds
// Unix milliseconds.
type timeValue struct {
	ms  *int64
	now func() time.Time
}

func (t timeValue) String() string {
	if t.ms == nil || *t.ms == 0 {
		return ""
	}
	return time.UnixMilli(*t.ms).UTC().Format(time.RFC3339)
}

func (t timeValue) Set(v string) error {
	if d, err := time.ParseDuration(v); err == nil && d >= 0 {
		*t.ms = t.now().Add(-d).UnixMilli()
		return nil
	}
	at, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return fmt.Errorf("%q is neither a duration before now, such as 15m, nor a time such as 2026-12-21T10:00:00Z", v)
	}
	*t.ms = at.UnixMilli()
	return nil
}

func (timeValue) Type() string { return "time" }

// readJSON reads a JSON value: inline when data is set, or else from the
// file path, standard input for "-". With neither it returns nil.
func (c *cli) readJSON(path, data, what string) (any, error) {
	var raw []byte
	switch {
	case data != "" && path != "":
		return nil, failure.Usagef("give the %s inline or from a file, not both", what)
	case data != "":
		raw = []byte(data)
	case path == "-":
		var err error
		if raw, err = io.ReadAll(c.app.Stdin); err != nil {
			return nil, failure.Wrap(err, "could not read the "+what+" from standard input", "")
		}
	case path != "":
		var err error
		if raw, err = readFile(path); err != nil {
			return nil, failure.Wrap(err, "could not read the "+what+" from "+path, "")
		}
	default:
		return nil, nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, failure.Wrap(err, "the "+what+" is not JSON", "")
	}
	return v, nil
}

// readFile reads a file the user names. cs runs with the user's own
// permissions, so it may read whatever the user names.
func readFile(path string) ([]byte, error) {
	return os.ReadFile(path) //nolint:gosec // G304: the user names the file, read with the user's own permissions
}
