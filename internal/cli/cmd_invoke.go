package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/fundir"
	"github.com/osvaldoandrade/sous/internal/cli/output"
)

// published is what cs publish prints.
type published struct {
	Function string `json:"function"`
	DraftID  string `json:"draft_id"`
	api.VersionPublished
	Alias string `json:"alias,omitempty"`
}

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
			"  cs publish hello . --sign-key acme.key",
		Args: positional("<function>", "[<dir>]"),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir := "."
			if len(args) > 1 {
				dir = args[1]
			}
			return c.publish(cmd.Context(), args[0], dir, p)
		},
	}
	p.add(cmd.Flags())
	return calls(cmd, "uploadDraft", "publishVersion")
}

func (c *cli) publish(ctx context.Context, function, dir string, p publishFlags) error {
	config, err := p.config()
	if err != nil {
		return err
	}
	sign, err := p.signer()
	if err != nil {
		return err
	}
	fn, err := fundir.Read(dir)
	if err != nil {
		return err
	}
	s, err := c.session(ctx)
	if err != nil {
		return err
	}
	draft, err := s.Functions.UploadDraft(ctx, function, client.Draft{Files: fn.Files})
	if err != nil {
		return err
	}
	// Limits left out take the manifest's, as Deploy does: they are part of
	// what a signature covers.
	config.TimeoutMS = firstNonZero(config.TimeoutMS, fn.Manifest.Limits.TimeoutMS)
	config.MemoryMB = firstNonZero(config.MemoryMB, fn.Manifest.Limits.MemoryMB)
	config.MaxConcurrency = firstNonZero(config.MaxConcurrency, fn.Manifest.Limits.MaxConcurrency)
	opts := []client.CallOption{client.IdempotencyKey(client.NewIdempotencyKey())}
	if sign != nil {
		header, err := sign.sign(client.SignRequest{
			Tenant: s.Tenant(), Namespace: s.Namespace(), Function: function, Draft: draft, Config: config,
		}, fn.Manifest)
		if err != nil {
			return err
		}
		opts = append(opts, client.Signature(header))
	}
	version, err := s.Versions.Publish(ctx, function, api.PublishVersionRequest{DraftID: draft.DraftID, Config: config, Alias: p.alias}, opts...)
	if err != nil {
		return err
	}
	return output.One(c.printer, published{Function: function, DraftID: draft.DraftID, VersionPublished: version, Alias: p.alias},
		output.View[published]{Columns: []column[published]{
			{Name: "function", Value: func(p published) string { return p.Function }},
			{Name: "version", Value: func(p published) string { return num(p.Version) }},
			{Name: "alias", Value: func(p published) string { return p.Alias }},
			{Name: "sha256", Value: func(p published) string { return p.SHA256 }},
			{Name: "published", Value: func(p published) string { return output.Millis(p.PublishedAtMS) }},
		}})
}

func firstNonZero(values ...int) int {
	for _, v := range values {
		if v != 0 {
			return v
		}
	}
	return 0
}

func (c *cli) aliasCommand() *cobra.Command {
	set := calls(&cobra.Command{
		Use:     "set <function> <alias> <version>",
		Short:   "Point an alias at a version",
		Example: "  cs alias set hello prod 3",
		Args:    positional("<function>", "<alias>", "<version>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			v, err := parseVersion(args[2])
			if err != nil {
				return err
			}
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			alias, err := s.Aliases.Set(cmd.Context(), args[0], args[1], v)
			if err != nil {
				return err
			}
			return output.One(c.printer, alias, aliasView())
		},
	}, "setAlias")
	get := calls(&cobra.Command{
		Use:   "get <function> <alias>",
		Short: "Show the version an alias points at",
		Args:  positional("<function>", "<alias>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			alias, err := s.Aliases.Get(cmd.Context(), args[0], args[1])
			if err != nil {
				return err
			}
			return output.One(c.printer, alias, aliasView())
		},
	}, "getAlias")
	list := calls(&cobra.Command{
		Use:   "list <function>",
		Short: "List the aliases of a function",
		Args:  positional("<function>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			aliases, err := collect(s.Aliases.List(cmd.Context(), args[0], client.ListOptions{}))
			if err != nil {
				return err
			}
			return output.Many(c.printer, aliases, aliasView())
		},
	}, "listAliases")
	del := calls(&cobra.Command{
		Use:   "delete <function> <alias>",
		Short: "Delete an alias",
		Args:  positional("<function>", "<alias>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			if err := s.Aliases.Delete(cmd.Context(), args[0], args[1]); err != nil {
				return err
			}
			return c.printDeleted("alias", args[0]+"@"+args[1])
		},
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
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.invoke(cmd.Context(), args[0], o)
		},
	}
	f := cmd.Flags()
	f.StringVar(&o.event, "event", "", "File with the event, in JSON; - reads standard input")
	f.StringVar(&o.data, "data", "", "The event, in JSON")
	f.BoolVar(&o.async, "async", false, "Queue the invocation and print its activation")
	f.BoolVar(&o.wait, "wait", false, "With --async, wait for the activation to end and print it")
	f.StringVar(&o.idempotencyKey, "idempotency-key", "", "Run the invocation once for this key, however often it is sent")
	return calls(cmd, "invokeFunction", "getActivation")
}

func (c *cli) invoke(ctx context.Context, target string, o invokeOptions) error {
	if o.wait && !o.async {
		return failure.Usage("--wait waits for an invocation queued with --async", "add --async, or drop --wait: a synchronous invocation waits for its function")
	}
	ref, err := parseRef(target)
	if err != nil {
		return err
	}
	event, err := c.readJSON(o.event, o.data, "event")
	if err != nil {
		return err
	}
	s, err := c.session(ctx)
	if err != nil {
		return err
	}
	var opts []client.CallOption
	if o.idempotencyKey != "" {
		opts = append(opts, client.IdempotencyKey(o.idempotencyKey))
	}
	invokeRef := api.InvokeRef{Alias: ref.Alias, Version: ref.Version}
	if !o.async {
		res, err := s.Invocations.Sync(ctx, ref.Function, invokeRef, event, opts...)
		if err != nil {
			return err
		}
		if err := output.One(c.printer, res, invokeResultView()); err != nil {
			return err
		}
		return failureOf(failure.FromActivation(res.ActivationID, res.Status, res.Error))
	}
	if o.idempotencyKey == "" {
		// A key makes the queued invocation safe to repeat after a failure.
		opts = append(opts, client.IdempotencyKey(client.NewIdempotencyKey()))
	}
	queued, err := s.Invocations.Async(ctx, ref.Function, invokeRef, event, opts...)
	if err != nil {
		return err
	}
	if !o.wait {
		return output.One(c.printer, queued, invokeQueuedView())
	}
	activation, err := s.Invocations.Wait(ctx, queued.ActivationID)
	if err != nil {
		return err
	}
	if err := output.One(c.printer, activation, activationView()); err != nil {
		return err
	}
	return failureOf(failure.FromActivation(activation.ActivationID, activation.Status, activation.Error))
}

// failureOf returns f as an error: nil when there is no failure.
func failureOf(f *failure.Error) error {
	if f == nil {
		return nil
	}
	return f
}

// httpOptions are the flags of cs http.
type httpOptions struct {
	method, data   string
	headers        []string
	idempotencyKey string
	fail           bool
}

// webAnswer is what cs http prints of the answer of a function.
type webAnswer struct {
	Status   int                 `json:"status"`
	Headers  map[string][]string `json:"headers"`
	Body     any                 `json:"body"`
	Replayed bool                `json:"replayed,omitempty"`
	raw      []byte
}

func (c *cli) httpCommand() *cobra.Command {
	var o httpOptions
	cmd := &cobra.Command{
		Use:   "http <function>@<alias|version>[/<path>]",
		Short: "Send an HTTP request to a function through the gateway",
		Long: "Send an HTTP request to a version of a function through the HTTP gateway, with the\n" +
			"token of the profile, and print the answer of the function: its body as text, or\n" +
			"its status, headers and body with -o json. The method is POST when there is a\n" +
			"body, GET otherwise. Whatever status the function answers, the command exits 0,\n" +
			"unless --fail makes an answer outside 2xx exit 3, as a function that failed; an\n" +
			"error of the gateway itself ends it as any error of the API does.",
		Example: "  cs http hello@prod\n" +
			"  cs http hello@prod/orders/7 -X PUT -d @order.json -H 'Content-Type: application/json'\n" +
			"  cs http hello@prod --fail",
		Args: positional("<function>@<alias|version>[/<path>]"),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.web(cmd.Context(), args[0], o)
		},
	}
	f := cmd.Flags()
	f.StringVarP(&o.method, "method", "X", "", "HTTP method (default: POST with a body, GET without)")
	f.StringVarP(&o.data, "data", "d", "", "Body of the request, or @file to read it from a file")
	f.StringArrayVarP(&o.headers, "header", "H", nil, "Header of the request as 'Name: value'; repeat for more")
	f.StringVar(&o.idempotencyKey, "idempotency-key", "", "Run the function once for this key, however often the request is sent")
	f.BoolVar(&o.fail, "fail", false, "Exit 3 when the function answers with a status outside 2xx")
	return calls(cmd,
		"invokeWebGet", "invokeWebPost", "invokeWebPut", "invokeWebPatch", "invokeWebDelete",
		"invokeWebPathGet", "invokeWebPathPost", "invokeWebPathPut", "invokeWebPathPatch", "invokeWebPathDelete")
}

// parseWebTarget reads <function>@<alias|version>[/<path>][?<query>].
func parseWebTarget(s string) (client.WebRequest, error) {
	target, rawQuery, _ := strings.Cut(s, "?")
	ref, path, _ := strings.Cut(target, "/")
	fn, err := parseRef(ref)
	if err != nil {
		return client.WebRequest{}, err
	}
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return client.WebRequest{}, failure.Usagef("the query of %q is not one: %v", s, err)
	}
	req := client.WebRequest{Function: fn.Function, Ref: fn.Alias, Path: path}
	if fn.Version > 0 {
		req.Ref = strconv.FormatInt(fn.Version, 10)
	}
	if len(query) > 0 {
		req.Query = query
	}
	return req, nil
}

func (c *cli) web(ctx context.Context, target string, o httpOptions) error {
	req, err := parseWebTarget(target)
	if err != nil {
		return err
	}
	if strings.HasPrefix(o.data, "@") {
		if req.Body, err = readFile(strings.TrimPrefix(o.data, "@")); err != nil {
			return failure.Wrap(err, "could not read the body from "+strings.TrimPrefix(o.data, "@"), "")
		}
	} else if o.data != "" {
		req.Body = []byte(o.data)
	}
	req.Method = strings.ToUpper(o.method)
	if req.Method == "" {
		req.Method = http.MethodGet
		if req.Body != nil {
			req.Method = http.MethodPost
		}
	}
	for _, h := range o.headers {
		name, value, ok := strings.Cut(h, ":")
		if !ok || strings.TrimSpace(name) == "" {
			return failure.Usagef("-H %q: write 'Name: value'", h)
		}
		if req.Header == nil {
			req.Header = http.Header{}
		}
		req.Header.Add(strings.TrimSpace(name), strings.TrimSpace(value))
	}
	s, err := c.session(ctx)
	if err != nil {
		return err
	}
	var opts []client.CallOption
	if o.idempotencyKey != "" {
		opts = append(opts, client.IdempotencyKey(o.idempotencyKey))
	}
	res, err := s.Invocations.HTTP(ctx, req, opts...)
	if err != nil {
		return err
	}
	answer := webAnswer{Status: res.StatusCode, Headers: res.Header, Body: string(res.Body), Replayed: res.Replayed, raw: res.Body}
	if json.Valid(res.Body) {
		answer.Body = json.RawMessage(res.Body)
	}
	if err := output.One(c.printer, answer, webAnswerView()); err != nil {
		return err
	}
	if o.fail && (res.StatusCode < 200 || res.StatusCode > 299) {
		return &failure.Error{
			Kind:    failure.FunctionFailed,
			Message: fmt.Sprintf("the function answered %d %s", res.StatusCode, http.StatusText(res.StatusCode)),
			Hint:    "its answer is above; cs activation list --function " + req.Function + " finds its activation",
		}
	}
	return nil
}

// webAnswerView prints, as text, the body a function answered.
func webAnswerView() output.View[webAnswer] {
	return output.View[webAnswer]{
		Columns: []column[webAnswer]{
			{Name: "status", Value: func(a webAnswer) string { return strconv.Itoa(a.Status) }},
			{Name: "content type", Value: func(a webAnswer) string { return http.Header(a.Headers).Get("Content-Type") }},
			{Name: "bytes", Value: func(a webAnswer) string { return strconv.Itoa(len(a.raw)) }},
			{Name: "headers", Value: func(a webAnswer) string {
				names := make([]string, 0, len(a.Headers))
				for name := range a.Headers {
					names = append(names, name)
				}
				sort.Strings(names)
				return list(names)
			}},
		},
		Text: func(w io.Writer, a webAnswer) error {
			_, err := w.Write(a.raw)
			if err == nil && len(a.raw) > 0 && a.raw[len(a.raw)-1] != '\n' {
				_, err = io.WriteString(w, "\n")
			}
			return err
		},
	}
}
