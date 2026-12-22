package cli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/fundir"
	"github.com/osvaldoandrade/sous/internal/cli/localrun"
	"github.com/osvaldoandrade/sous/internal/cli/output"
	"github.com/osvaldoandrade/sous/internal/cli/templates"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// The outcomes of a check of cs doctor.
const (
	checkPass = "pass"
	checkWarn = "warn"
	checkFail = "fail"
)

// check is the outcome of one check of cs doctor.
type check struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
	Hint   string `json:"hint,omitempty"`
	// kind is the kind of failure a failed check makes the command end with.
	kind failure.Kind
}

func passed(name, detail string) check { return check{Name: name, Status: checkPass, Detail: detail} }

func failed(name string, kind failure.Kind, detail, hint string) check {
	return check{Name: name, Status: checkFail, Detail: detail, Hint: hint, kind: kind}
}

func checkView() output.View[check] {
	return output.View[check]{Columns: []column[check]{
		{Name: "check", Value: func(c check) string { return c.Name }},
		{Name: "status", Value: func(c check) string { return c.Status }},
		{Name: "detail", Value: func(c check) string {
			if c.Status != checkPass && c.Hint != "" {
				return strings.TrimPrefix(c.Detail+"; "+c.Hint, "; ")
			}
			return c.Detail
		}},
	}}
}

func (c *cli) doctorCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Check the profile, the server, Tikti and what cs fn test needs",
		Long: "Check what cs needs: a profile that is logged in, a control plane that is alive and\n" +
			"ready and accepts the session, the Tikti that renews it, a python3 for cs-python\n" +
			"functions, and the local runtime of cs fn test. Each check passes, warns or fails;\n" +
			"the command fails when one fails, with the exit status of the first that did.",
		Args: positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.doctor(cmd.Context())
		},
	}
	return calls(cmd, "getHealth", "getReadiness", "getInfo", "getLoginInfo", "getWhoami")
}

func (c *cli) doctor(ctx context.Context) error {
	checks := []check{c.checkProfile(), c.checkPython(), c.checkRuntime(ctx), c.checkConfigDir()}
	if err := output.Many(c.printer, checks, checkView()); err != nil {
		return err
	}
	for _, ch := range checks {
		if ch.Status == checkFail {
			return &failure.Error{Kind: ch.kind, Message: "cs doctor: the check " + ch.Name + " failed", Hint: ch.Hint}
		}
	}
	return nil
}

func (c *cli) checkProfile() check {
	t, err := c.loggedIn()
	if err != nil {
		e := failure.Of(err)
		return failed("profile", failure.Local, e.Message, e.Hint)
	}
	return passed("profile", "profile "+t.Name+": tenant "+t.Profile.Tenant+" at "+t.Profile.APIURL)
}

func (c *cli) checkPython() check {
	path, err := c.app.LookPath("python3")
	if err != nil {
		return check{
			Name: "python3", Status: checkWarn, Detail: "no python3 on the PATH",
			Hint: "install Python 3 to run cs-python functions with cs fn test",
		}
	}
	return passed("python3", path)
}

// checkRuntime runs the default template of cs-js offline, as cs fn test
// runs a function.
func (c *cli) checkRuntime(ctx context.Context) check {
	dir, err := os.MkdirTemp("", "cs-doctor-*")
	if err != nil {
		return failed("runtime", failure.Local, err.Error(), "")
	}
	defer func() { _ = os.RemoveAll(dir) }()
	files, err := templates.Render(domain.RuntimeCSJS, templates.Default, templates.Variables{Name: "doctor"})
	if err == nil {
		for name, data := range files {
			if err = os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
				break
			}
		}
	}
	var fn fundir.Function
	if err == nil {
		fn, err = fundir.Read(dir)
	}
	var res localrun.Result
	if err == nil {
		res, err = localrun.Offline(c.app.Runtimes, c.app.Now).Run(ctx, fn, localrun.Input{})
	}
	switch {
	case err != nil:
		return failed("runtime", failure.Local, err.Error(), "")
	case res.Invocation.Status != "success":
		return failed("runtime", failure.FunctionFailed, "the cs-js runtime answered "+res.Invocation.Status+": "+errorText(res.Invocation.Error),
			"report it with the output of cs version")
	}
	return passed("runtime", "cs-js ran the http-handler template")
}

// checkConfigDir checks that cs can write its profiles.
func (c *cli) checkConfigDir() check {
	dir := c.profiles().Dir()
	if c.app.ConfigDir == "" {
		return failed("config-dir", failure.Local, "no configuration directory", "set HOME, or XDG_CONFIG_HOME on Linux")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return failed("config-dir", failure.Local, err.Error(), "make "+dir+" writable")
	}
	probe, err := os.CreateTemp(dir, ".doctor-*")
	if err != nil {
		return failed("config-dir", failure.Local, err.Error(), "make "+dir+" writable")
	}
	_ = probe.Close()
	if err := os.Remove(probe.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return failed("config-dir", failure.Local, err.Error(), "")
	}
	return passed("config-dir", dir)
}
