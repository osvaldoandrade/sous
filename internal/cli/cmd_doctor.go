package cli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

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
	checks := c.checkServer(ctx)
	checks = append(checks, c.checkPython(), c.checkRuntime(ctx), c.checkConfigDir())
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

// doctorTimeout bounds each request of cs doctor.
const doctorTimeout = 5 * time.Second

// checkServer checks the profile, then what it reaches: the control plane,
// alive and ready, the session it accepts, and the Tikti that renews it.
func (c *cli) checkServer(ctx context.Context) []check {
	t, err := c.loggedIn(ctx)
	if err != nil {
		e := failure.Of(err)
		return []check{failed("profile", failure.Local, e.Message, e.Hint)}
	}
	where := "profile " + t.Name
	if !t.Saved {
		where = "no profile"
	}
	detail := where + ": " + describeLogin(t) + ", at " + t.Profile.APIURL
	if t.Profile.Tenant != "" {
		detail += ", tenant " + t.Profile.Tenant
	}
	checks := []check{passed("profile", detail)}
	s, err := c.session(ctx)
	if err != nil {
		e := failure.Of(err)
		return append(checks, failed("control-plane", e.Kind, e.Message, e.Hint))
	}
	call := func(name string, do func(context.Context) (string, error)) check {
		ctx, cancel := context.WithTimeout(ctx, doctorTimeout)
		defer cancel()
		detail, err := do(ctx)
		if err != nil {
			e := failure.Of(explain(err))
			return failed(name, e.Kind, e.Error(), e.Hint)
		}
		return passed(name, detail)
	}
	checks = append(checks,
		call("control-plane", func(ctx context.Context) (string, error) {
			if _, err := s.Health.Live(ctx); err != nil {
				return "", err
			}
			info, err := s.Info.Get(ctx)
			if err != nil {
				return "", err
			}
			return "Sous " + info.Version + " at " + s.BaseURL() + ", API " + info.APIVersion, nil
		}),
		call("ready", func(ctx context.Context) (string, error) {
			status, err := s.Health.Ready(ctx)
			return status.Status, err
		}),
		call("session", func(ctx context.Context) (string, error) {
			who, err := s.Auth.Whoami(ctx)
			return who.Sub + " of tenant " + who.Tenant, err
		}),
		c.checkTikti(ctx, s),
	)
	return checks
}

// checkTikti checks the Tikti that renews the token of the profile: it
// exchanges the API key for a new token, which is stored as a renewal is.
func (c *cli) checkTikti(ctx context.Context, s *session) check {
	if s.target.Credential.APIKey == "" {
		return check{
			Name: "tikti", Status: checkWarn, Detail: "the credential is an access token, which is not renewed",
			Hint: "log in with an API key to keep the session alive",
		}
	}
	ctx, cancel := context.WithTimeout(ctx, doctorTimeout)
	defer cancel()
	current, err := s.tokens.Token(ctx)
	if err == nil {
		_, err = s.tokens.Refresh(ctx, current)
	}
	if err != nil {
		e := failure.Of(explain(err))
		return failed("tikti", e.Kind, e.Error(), e.Hint)
	}
	at := s.target.Profile.TokenURL
	if at == "" {
		at = "the Tikti the control plane names"
	} else {
		at = origin(at)
	}
	return passed("tikti", "renewed the token at "+at)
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
