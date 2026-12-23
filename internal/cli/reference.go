package cli

import (
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/clidoc"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/keychain"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// Reference writes the reference of cs, as wiki/Reference-CLI.md has it:
// what every command says about itself, after what all of them share.
func Reference(w io.Writer, a App) error {
	var pre strings.Builder
	pre.WriteString("<!-- Generated from the commands of cs: go test ./internal/cli -run TestTheReferenceIsCurrent -update. Do not edit. -->\n\n")
	pre.WriteString("This page lists every command of `cs`, the command line of Sous, as `cs <command> --help` prints it. " +
		"[CLI](Developers-CLI) tells how to use them. Each command is a call, or a few, of the Go SDK " +
		"(package `client`), and the page names the operations of the [REST API](Developers-REST-API) each one sends.\n\n")
	pre.WriteString("## Profiles\n\n")
	fmt.Fprintf(&pre, "`cs auth login` stores a profile, `%s` unless `--profile`, `$%s` or `cs profile use` names another, in the directory `%s` "+
		"of the user's configuration directory (`os.UserConfigDir`). `%s` keeps where the profile sends its requests: "+
		"`api_url`, `gateway_url`, `tenant`, `namespace` and `token_url`, and `credential_store` when it is `%s`. `%s`, readable by the user alone, keeps how "+
		"it proves who it is: `api_key`, `token` and `token_expires_at`. A profile logged in with `--credential-store %s` keeps them "+
		"in the keychain of the system instead, the macOS keychain or the Secret Service of Linux, as the item of service `%s` "+
		"whose account is the name of the profile. Both files are replaced in one step. "+
		"The session of earlier versions of `cs`, `code-sous/auth.json`, becomes the profile `%s` the first time.\n\n",
		profile.DefaultName, EnvProfile, profile.DirName, profile.ConfigFile, profile.KeychainStore, profile.CredentialsFile,
		profile.KeychainStore, keychain.Service, profile.DefaultName)
	pre.WriteString("Each field of a command's target comes from the first of: its flag, its variable, the profile, its default. " +
		"The credential comes from `$" + EnvCredential + "`, then `$" + EnvToken + "`, then the profile: a credential of the environment " +
		"overrides the profile's and is never stored, so that `cs` runs on variables alone, with no file. Without a tenant, " +
		"`cs` asks the control plane for the tenant of the token.\n\n")
	pre.WriteString("| Variable | Overrides |\n| --- | --- |\n")
	for _, v := range [][2]string{
		{EnvProfile, "the profile, when `--profile` is not given; else the one of `cs profile use`, or `default`"},
		{EnvAPIURL, "the URL of the control plane"},
		{EnvGatewayURL, "the URL of the HTTP gateway"},
		{EnvTenant, "the tenant"},
		{EnvNamespace, "the namespace, when `--namespace` is not given"},
		{EnvCredential, "the credential: an API key, exchanged for tokens in memory; `cs auth login` stores it when no flag gives one"},
		{EnvToken, "the credential, when `$" + EnvCredential + "` is not set: an access token, used as it is; `cs auth login` stores it when no flag and no `$" + EnvCredential + "` give a credential"},
	} {
		fmt.Fprintf(&pre, "| `%s` | %s |\n", v[0], v[1])
	}
	pre.WriteString("\n## Output\n\nEvery command prints in the format of `-o`: `text` for people, `table`, `json` or `yaml`. " +
		"JSON and YAML have the fields of the API. Errors go to standard error; with `-o json` an error is one JSON object, " +
		"`{\"error\":{\"message\",\"code\",\"status\",\"request_id\",\"activation_id\",\"details\",\"cause\",\"hint\",\"exit_code\"}}`.\n\n")
	pre.WriteString("## Exit codes\n\n| Code | Meaning |\n| --- | --- |\n")
	for _, s := range failure.ExitStatuses() {
		fmt.Fprintf(&pre, "| `%d` | %s |\n", s.Code, s.Meaning)
	}
	root := a.Command()
	return clidoc.Markdown(w, root, clidoc.Options{
		Title:    "Reference: CLI",
		Preamble: pre.String(),
		Operations: func(cmd *cobra.Command) []string {
			if ops := cmd.Annotations[operationsAnnotation]; ops != "" {
				return strings.Split(ops, ",")
			}
			return nil
		},
	})
}
