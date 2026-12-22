package cli

import (
	"sort"
	"strings"

	"github.com/spf13/cobra"
)

// operationsAnnotation is the annotation of a command that lists the
// operations of the API it calls, by their operationId in
// api/openapi/openapi.yaml.
const operationsAnnotation = "sous/operations"

// calls records on cmd the operations of the API it calls.
func calls(cmd *cobra.Command, operations ...string) *cobra.Command {
	if cmd.Annotations == nil {
		cmd.Annotations = map[string]string{}
	}
	cmd.Annotations[operationsAnnotation] = strings.Join(operations, ",")
	return cmd
}

// Operations returns the operations of the API that the commands under cmd
// call, each with the commands that call it, sorted. Hidden commands, which
// repeat others under the names cs had before, are left out.
func Operations(cmd *cobra.Command) map[string][]string {
	out := map[string][]string{}
	var walk func(*cobra.Command)
	walk = func(c *cobra.Command) {
		if c.Hidden {
			return
		}
		if ops := c.Annotations[operationsAnnotation]; ops != "" {
			for _, op := range strings.Split(ops, ",") {
				out[op] = append(out[op], c.CommandPath())
			}
		}
		for _, child := range c.Commands() {
			walk(child)
		}
	}
	walk(cmd)
	for _, paths := range out {
		sort.Strings(paths)
	}
	return out
}
