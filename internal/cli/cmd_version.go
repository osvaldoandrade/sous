package cli

import (
	"io"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/internal/cli/output"
	"github.com/osvaldoandrade/sous/internal/version"
)

func (c *cli) versionCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the version of cs",
		Args:  positional(),
		RunE: func(*cobra.Command, []string) error {
			return output.One(c.printer, c.app.Version, output.View[version.Info]{
				Columns: []column[version.Info]{
					{Name: "version", Value: func(i version.Info) string { return i.Version }},
					{Name: "commit", Value: func(i version.Info) string { return i.Commit }},
					{Name: "date", Value: func(i version.Info) string { return i.Date }},
					{Name: "go", Value: func(i version.Info) string { return i.Go }},
				},
				Text: func(w io.Writer, i version.Info) error {
					_, err := io.WriteString(w, "cs "+i.String()+"\n")
					return err
				},
			})
		},
	}
}
