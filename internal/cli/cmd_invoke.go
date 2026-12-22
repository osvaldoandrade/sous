package cli

import (
	"github.com/spf13/cobra"
)

func (c *cli) publishCommand() *cobra.Command {
	var p publishFlags
	cmd := &cobra.Command{
		Use:   "publish <function> [<dir>]",
		Short: "Upload the code of a function and publish it as its next version",
		Long: "Upload the function in a directory, the current one by default, as a draft of a\n" +
			"function that exists, and publish the draft as its next version. With --sign-key\n" +
			"the publish carries the signature of the version, which an installation with\n" +
			"plugins.signing.required needs; cs signing-key rotate --out writes the key.",
		Example: "  cs publish hello examples/hello --alias prod --invoke-http-roles cs:function:invoke:api\n" +
			"  cs publish hello . --sign-key ~/.sous/acme.key",
		Args: positional("<function>", "[<dir>]"),
		RunE: pending,
	}
	p.add(cmd.Flags(), "")
	return calls(cmd, "uploadDraft", "publishVersion")
}

func (c *cli) aliasCommand() *cobra.Command {
	set := calls(&cobra.Command{
		Use:     "set <function> <alias> <version>",
		Short:   "Point an alias at a version",
		Example: "  cs alias set hello prod 3",
		Args:    positional("<function>", "<alias>", "<version>"),
		RunE:    pending,
	}, "setAlias")
	get := calls(&cobra.Command{
		Use:   "get <function> <alias>",
		Short: "Show the version an alias points at",
		Args:  positional("<function>", "<alias>"),
		RunE:  pending,
	}, "getAlias")
	list := calls(&cobra.Command{
		Use:   "list <function>",
		Short: "List the aliases of a function",
		Args:  positional("<function>"),
		RunE:  pending,
	}, "listAliases")
	del := calls(&cobra.Command{
		Use:   "delete <function> <alias>",
		Short: "Delete an alias",
		Args:  positional("<function>", "<alias>"),
		RunE:  pending,
	}, "deleteAlias")
	return newGroup("alias", "Point the aliases of a function at its versions", set, get, list, del)
}

// invokeOptions are the flags of cs invoke.
type invokeOptions struct {
	event, data    string
	async, wait    bool
	idempotencyKey string
}

func (c *cli) invokeCommand() *cobra.Command {
	var o invokeOptions
	cmd := &cobra.Command{
		Use:   "invoke <function>@<alias|version>",
		Short: "Run a function and print what it answered",
		Long: "Run a version of a function through the control plane and print its outcome. The\n" +
			"command exits 3 when the function ran and failed. With --async the invocation is\n" +
			"queued and its activation printed; --wait then waits for it to end.",
		Example: "  cs invoke hello@prod --event examples/hello/event.json\n" +
			"  cs invoke hello@3 --data '{\"name\":\"ada\"}'\n" +
			"  cs invoke hello@prod --async --wait",
		Args: positional("<function>@<alias|version>"),
		RunE: pending,
	}
	f := cmd.Flags()
	f.StringVar(&o.event, "event", "", "File with the event, in JSON; - reads standard input")
	f.StringVar(&o.data, "data", "", "The event, in JSON")
	f.BoolVar(&o.async, "async", false, "Queue the invocation and print its activation")
	f.BoolVar(&o.wait, "wait", false, "With --async, wait for the activation to end and print it")
	f.StringVar(&o.idempotencyKey, "idempotency-key", "", "Run the invocation once for this key, however often it is sent")
	return calls(cmd, "invokeFunction", "getActivation")
}

// httpOptions are the flags of cs http.
type httpOptions struct {
	method, data   string
	headers        []string
	idempotencyKey string
}

func (c *cli) httpCommand() *cobra.Command {
	var o httpOptions
	cmd := &cobra.Command{
		Use:   "http <function>@<alias|version>[/<path>]",
		Short: "Send an HTTP request to a function through the gateway",
		Long: "Send an HTTP request to a version of a function through the HTTP gateway, with the\n" +
			"token of the profile, and print the answer of the function. The method is POST\n" +
			"when there is a body, GET otherwise.",
		Example: "  cs http hello@prod\n" +
			"  cs http hello@prod/orders/7 -X PUT -d @order.json -H 'Content-Type: application/json'",
		Args: positional("<function>@<alias|version>[/<path>]"),
		RunE: pending,
	}
	f := cmd.Flags()
	f.StringVarP(&o.method, "method", "X", "", "HTTP method (default: POST with a body, GET without)")
	f.StringVarP(&o.data, "data", "d", "", "Body of the request, or @file to read it from a file")
	f.StringArrayVarP(&o.headers, "header", "H", nil, "Header of the request as 'Name: value'; repeat for more")
	f.StringVar(&o.idempotencyKey, "idempotency-key", "", "Run the function once for this key, however often the request is sent")
	return calls(cmd,
		"invokeWebGet", "invokeWebPost", "invokeWebPut", "invokeWebPatch", "invokeWebDelete",
		"invokeWebPathGet", "invokeWebPathPost", "invokeWebPathPut", "invokeWebPathPatch", "invokeWebPathDelete")
}
