// Command conformance runs the conformance suite of the SDKs with the Go SDK
// against a running Sous, as sdk/conformance/README.md specifies: it reads
// the environment, runs the scenarios of scenarios.json one after the other,
// prints PASS or FAIL for each, and exits with 1 when one failed and with 2
// when it could not run.
//
//	go run ./sdk/conformance/cmd/conformance
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"

	"github.com/osvaldoandrade/sous/sdk/conformance"
	"github.com/osvaldoandrade/sous/sdk/conformance/gosdk"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run runs the suite and returns the exit status: 0 when every scenario
// passed, 1 when one failed, 2 when the suite could not run.
func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("conformance", flag.ContinueOnError)
	flags.SetOutput(stderr)
	suitePath := flags.String("suite", or(getenv(gosdk.EnvSuite), filepath.Join("sdk", "conformance", "scenarios.json")), "the suite to run")
	fixtures := flags.String("fixtures", or(getenv(gosdk.EnvFixtures), filepath.Join("sdk", "conformance", "fixtures")), "the directory of the fixtures")
	verbose := flags.Bool("v", false, "write each step on standard error")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	fail := func(err error) int {
		_, _ = fmt.Fprintln(stderr, "conformance:", err)
		return 2
	}
	var filter *regexp.Regexp
	if expr := strings.TrimSpace(getenv(gosdk.EnvRun)); expr != "" {
		re, err := regexp.Compile(expr)
		if err != nil {
			return fail(fmt.Errorf("%s: %w", gosdk.EnvRun, err))
		}
		filter = re
	}
	suite, err := conformance.Load(*suitePath)
	if err != nil {
		return fail(err)
	}
	exists := func(name string) bool {
		_, err := os.Stat(filepath.Join(*fixtures, name, "manifest.json"))
		return err == nil
	}
	if problems := suite.Validate(exists); len(problems) > 0 {
		return fail(fmt.Errorf("the suite is not valid: %s", strings.Join(problems, "; ")))
	}
	clients, env, err := gosdk.FromEnv(getenv)
	if err != nil {
		return fail(err)
	}
	r := &conformance.Runner{Dispatcher: gosdk.NewDispatcher(clients), Env: env, Fixtures: *fixtures, Out: stdout}
	if *verbose {
		r.Log = stderr
	}
	failed, err := r.Run(ctx, suite, filter)
	if err != nil {
		return fail(err)
	}
	if failed > 0 {
		_, _ = fmt.Fprintf(stderr, "conformance: scenarios that failed: %d\n", failed)
		return 1
	}
	return 0
}

// or returns value, or fallback when value is empty.
func or(value, fallback string) string {
	if value = strings.TrimSpace(value); value != "" {
		return value
	}
	return fallback
}
