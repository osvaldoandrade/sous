package clidoc

import (
	"bytes"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func tree() *cobra.Command {
	root := &cobra.Command{Use: "cs", Short: "The command line"}
	root.PersistentFlags().StringP("output", "o", "text", "Output format: text or json")
	fn := &cobra.Command{Use: "fn", Short: "Manage functions"}
	create := &cobra.Command{
		Use:   "create <name>",
		Short: "Create a function",
		Long:  "Create a function in the\nnamespace.\n\nThe name | is kept.",
		Example: "  cs fn create hello\n" +
			"  cs fn create hello --runtime python",
		Annotations: map[string]string{"ops": "createFunction"},
		Run:         func(*cobra.Command, []string) {},
	}
	create.Flags().String("runtime", "js", "Runtime: js or python")
	create.Flags().Bool("dry-run", false, "Only say what would be done")
	create.Flags().IntP("count", "c", 0, "How many")
	hidden := &cobra.Command{Use: "secret", Short: "Hidden", Hidden: true, Run: func(*cobra.Command, []string) {}}
	fn.AddCommand(create, hidden)
	version := &cobra.Command{Use: "version", Short: "Print the version.", Run: func(*cobra.Command, []string) {}}
	root.AddCommand(fn, version)
	return root
}

func TestMarkdown(t *testing.T) {
	var b bytes.Buffer
	err := Markdown(&b, tree(), Options{
		Title:    "Reference: CLI",
		Preamble: "Generated.\n",
		Operations: func(cmd *cobra.Command) []string {
			if ops := cmd.Annotations["ops"]; ops != "" {
				return strings.Split(ops, ",")
			}
			return nil
		},
		OperationLink: func(op string) string { return "Developers-REST-API#" + strings.ToLower(op) },
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "# Reference: CLI\n\n" +
		"Generated.\n\n" +
		"## Global flags\n\nEvery command takes these flags.\n\n" +
		"| Flag | Default | Meaning |\n| --- | --- | --- |\n" +
		"| `-o`, `--output <string>` | `text` | Output format: text or json. |\n\n" +
		"## cs fn\n\nManage functions.\n\n" +
		"| Command | Does |\n| --- | --- |\n" +
		"| [`cs fn create`](#cs-fn-create) | Create a function. |\n\n" +
		"## cs fn create\n\nCreate a function.\n\n" +
		"```text\ncs fn create <name> [flags]\n```\n\n" +
		"Create a function in the namespace.\n\nThe name | is kept.\n\n" +
		"Examples:\n\n```bash\ncs fn create hello\ncs fn create hello --runtime python\n```\n\n" +
		"| Flag | Default | Meaning |\n| --- | --- | --- |\n" +
		"| `-c`, `--count <int>` |  | How many. |\n" +
		"| `--dry-run` |  | Only say what would be done. |\n" +
		"| `--runtime <string>` | `js` | Runtime: js or python. |\n\n" +
		"Calls [`createFunction`](Developers-REST-API#createfunction).\n\n" +
		"## cs version\n\nPrint the version.\n\n" +
		"```text\ncs version\n```\n"
	if got := b.String(); got != want {
		t.Fatalf("got\n%q\nwant\n%q", got, want)
	}
}

func TestCommandsLeavesOutWhatHelpDoesNotList(t *testing.T) {
	var paths []string
	for _, c := range Commands(tree()) {
		paths = append(paths, c.CommandPath())
	}
	if got := strings.Join(paths, ","); got != "cs fn,cs fn create,cs version" {
		t.Fatalf("got %s", got)
	}
}

func TestAnchor(t *testing.T) {
	for in, want := range map[string]string{"cs fn create": "cs-fn-create", "cs signing-key rotate": "cs-signing-key-rotate", "Global flags": "global-flags"} {
		if got := anchor(in); got != want {
			t.Errorf("anchor(%q) = %q, want %q", in, got, want)
		}
	}
}
