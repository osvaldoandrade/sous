// Package gosdk runs the conformance suite of the SDKs with the Go SDK,
// package client: it maps each method of the suite to a call of the client,
// and builds the clients of the principals from the environment that
// sdk/conformance/README.md describes.
package gosdk

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"iter"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/sdk/conformance"
)

// Dispatcher makes the calls of the steps with the clients of the
// principals.
type Dispatcher struct {
	clients map[string]*client.Client
}

// NewDispatcher returns a Dispatcher with the client of each principal, by
// its name.
func NewDispatcher(clients map[string]*client.Client) *Dispatcher {
	return &Dispatcher{clients: clients}
}

// Call makes a call of a method of the suite.
func (d *Dispatcher) Call(ctx context.Context, c conformance.Call) (any, error) {
	cl, ok := d.clients[c.As]
	if !ok {
		return nil, fmt.Errorf("no client for the principal %q", c.As)
	}
	if c.Tenant != "" {
		cl = cl.WithTenant(c.Tenant)
	}
	if c.Namespace != "" {
		cl = cl.WithNamespace(c.Namespace)
	}
	method, ok := methods[c.Method]
	if !ok {
		return nil, fmt.Errorf("the Go runner has no method %s", c.Method)
	}
	out, err := method(ctx, cl, args{values: c.Args, fixtures: c.Fixtures})
	if e, ok := client.AsAPIError(err); ok {
		return nil, &conformance.APIError{Status: e.Status, Code: string(e.Code), RetryAfter: e.RetryAfter > 0, Message: e.Message}
	}
	return out, err
}

// args reads the arguments of a call.
type args struct {
	values   map[string]any
	fixtures string
}

func (a args) str(name string) string { s, _ := a.values[name].(string); return s }

func (a args) version() (int64, error) {
	switch v := a.values["version"].(type) {
	case float64:
		if v == float64(int64(v)) {
			return int64(v), nil
		}
	case int:
		return int64(v), nil
	case int64:
		return v, nil
	}
	return 0, fmt.Errorf("version %v is not a whole number", a.values["version"])
}

// decode reads an object argument into the request type of the method.
func (a args) decode(name string, into any) error {
	raw, err := json.Marshal(a.values[name])
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, into)
}

// opts are the call options: the Idempotency-Key when the step gives one.
func (a args) opts() []client.CallOption {
	if key := a.str("idempotency_key"); key != "" {
		return []client.CallOption{client.IdempotencyKey(key)}
	}
	return nil
}

// query returns the query parameters of the call as text.
func (a args) query() map[string]string {
	q, _ := a.values["query"].(map[string]any)
	out := make(map[string]string, len(q))
	for k, v := range q {
		switch x := v.(type) {
		case string:
			out[k] = x
		case float64:
			out[k] = strconv.FormatFloat(x, 'f', -1, 64)
		default:
			out[k] = fmt.Sprint(x)
		}
	}
	return out
}

func (a args) list() client.ListOptions {
	q := a.query()
	limit, _ := strconv.Atoi(q["limit"])
	return client.ListOptions{Limit: limit, Cursor: q["cursor"]}
}

// millis reads a time of the query, in UNIX milliseconds.
func (a args) millis(name string) (time.Time, error) {
	text := a.query()[name]
	if text == "" {
		return time.Time{}, nil
	}
	ms, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s %q is not UNIX milliseconds", name, text)
	}
	return time.UnixMilli(ms), nil
}

func (a args) activationOptions() (client.ActivationListOptions, error) {
	q := a.query()
	since, err := a.millis("since")
	if err != nil {
		return client.ActivationListOptions{}, err
	}
	until, err := a.millis("until")
	return client.ActivationListOptions{
		ListOptions: a.list(), Namespace: q["namespace"], Function: q["function"], Status: q["status"], Since: since, Until: until,
	}, err
}

func (a args) auditOptions() (client.AuditListOptions, error) {
	q := a.query()
	since, err := a.millis("since")
	return client.AuditListOptions{ListOptions: a.list(), Since: since, Actor: q["actor"], Action: q["action"]}, err
}

// collect reads every item of a list.
func collect[T any](seq iter.Seq2[T, error]) ([]T, error) {
	items := []T{}
	for item, err := range seq {
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, nil
}

type method func(ctx context.Context, c *client.Client, a args) (any, error)

// request decodes the body of a call into its request type, and calls f.
func request[R any](f func(ctx context.Context, c *client.Client, a args, req R) (any, error)) method {
	return func(ctx context.Context, c *client.Client, a args) (any, error) {
		var req R
		if err := a.decode("body", &req); err != nil {
			return nil, fmt.Errorf("body: %w", err)
		}
		return f(ctx, c, a, req)
	}
}

// none is the result of a method that returns nothing.
func none(err error) (any, error) { return nil, err }

// methods are the calls of the Go client, by the names of the methods of the
// suite.
var methods = map[string]method{
	"health.live":   func(ctx context.Context, c *client.Client, _ args) (any, error) { return c.Health.Live(ctx) },
	"health.ready":  func(ctx context.Context, c *client.Client, _ args) (any, error) { return c.Health.Ready(ctx) },
	"info.get":      func(ctx context.Context, c *client.Client, _ args) (any, error) { return c.Info.Get(ctx) },
	"auth.provider": func(ctx context.Context, c *client.Client, _ args) (any, error) { return c.Auth.Provider(ctx) },
	"auth.whoami":   func(ctx context.Context, c *client.Client, _ args) (any, error) { return c.Auth.Whoami(ctx) },

	"namespaces.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return collect(c.Namespaces.List(ctx, a.list()))
	},
	"namespaces.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Namespaces.ListPage(ctx, a.list())
	},

	"functions.create": request(func(ctx context.Context, c *client.Client, a args, req api.CreateFunctionRequest) (any, error) {
		return c.Functions.Create(ctx, req, a.opts()...)
	}),
	"functions.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return collect(c.Functions.List(ctx, a.list()))
	},
	"functions.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Functions.ListPage(ctx, a.list())
	},
	"functions.get": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Functions.Get(ctx, a.str("function"))
	},
	"functions.delete": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return none(c.Functions.Delete(ctx, a.str("function")))
	},
	"functions.uploadDraft": request(func(ctx context.Context, c *client.Client, a args, req api.UploadDraftRequest) (any, error) {
		files := make(map[string][]byte, len(req.Files))
		for name, encoded := range req.Files {
			data, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				return nil, fmt.Errorf("body.files.%s: %w", name, err)
			}
			files[name] = data
		}
		return c.Functions.UploadDraft(ctx, a.str("function"), client.Draft{Files: files}, a.opts()...)
	}),
	"functions.deploy": func(ctx context.Context, c *client.Client, a args) (any, error) {
		var config api.VersionConfig
		if err := a.decode("config", &config); err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
		dir := filepath.Join(a.fixtures, a.str("fixture"))
		result, err := c.Functions.Deploy(ctx, dir, client.DeployOptions{Name: a.str("function"), Alias: a.str("alias"), Config: config})
		if err != nil {
			return nil, err
		}
		return result.Version, nil
	},

	"versions.publish": request(func(ctx context.Context, c *client.Client, a args, req api.PublishVersionRequest) (any, error) {
		return c.Versions.Publish(ctx, a.str("function"), req, a.opts()...)
	}),
	"versions.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return collect(c.Versions.List(ctx, a.str("function"), a.list()))
	},
	"versions.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Versions.ListPage(ctx, a.str("function"), a.list())
	},
	"versions.get": func(ctx context.Context, c *client.Client, a args) (any, error) {
		v, err := a.version()
		if err != nil {
			return nil, err
		}
		return c.Versions.Get(ctx, a.str("function"), v)
	},
	"versions.sbom": func(ctx context.Context, c *client.Client, a args) (any, error) {
		v, err := a.version()
		if err != nil {
			return nil, err
		}
		raw, err := c.Versions.SBOM(ctx, a.str("function"), v)
		if err != nil {
			return nil, err
		}
		var doc any
		if err := json.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("the SBOM is not JSON: %w", err)
		}
		return doc, nil
	},

	"aliases.set": request(func(ctx context.Context, c *client.Client, a args, req api.SetAliasRequest) (any, error) {
		return c.Aliases.Set(ctx, a.str("function"), a.str("alias"), req.Version, a.opts()...)
	}),
	"aliases.get": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Aliases.Get(ctx, a.str("function"), a.str("alias"))
	},
	"aliases.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return collect(c.Aliases.List(ctx, a.str("function"), a.list()))
	},
	"aliases.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Aliases.ListPage(ctx, a.str("function"), a.list())
	},
	"aliases.delete": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return none(c.Aliases.Delete(ctx, a.str("function"), a.str("alias")))
	},

	"invocations.sync": request(func(ctx context.Context, c *client.Client, a args, req api.InvokeAPIRequest) (any, error) {
		return c.Invocations.Sync(ctx, a.str("function"), req.Ref, req.Event, a.opts()...)
	}),
	"invocations.async": request(func(ctx context.Context, c *client.Client, a args, req api.InvokeAPIRequest) (any, error) {
		return c.Invocations.Async(ctx, a.str("function"), req.Ref, req.Event, a.opts()...)
	}),
	"invocations.wait": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Invocations.Wait(ctx, a.str("activation_id"))
	},
	"invocations.http": web,

	"activations.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		opts, err := a.activationOptions()
		if err != nil {
			return nil, err
		}
		return collect(c.Activations.List(ctx, opts))
	},
	"activations.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		opts, err := a.activationOptions()
		if err != nil {
			return nil, err
		}
		return c.Activations.ListPage(ctx, opts)
	},
	"activations.get": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Activations.Get(ctx, a.str("activation_id"))
	},
	"activations.tree": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Activations.Tree(ctx, a.str("activation_id"))
	},

	"logs.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		entries, err := collect(c.Logs.List(ctx, a.str("activation_id"), a.list()))
		if err != nil {
			return nil, err
		}
		lines := make([]string, len(entries))
		for i, e := range entries {
			lines[i] = e.Line
		}
		return lines, nil
	},
	"logs.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Logs.ListPage(ctx, a.str("activation_id"), a.list())
	},
	"logs.follow": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return collect(c.Logs.Follow(ctx, a.str("activation_id"), a.list()))
	},

	"schedules.create": request(func(ctx context.Context, c *client.Client, a args, req api.CreateScheduleRequest) (any, error) {
		return c.Schedules.Create(ctx, req, a.opts()...)
	}),
	"schedules.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return collect(c.Schedules.List(ctx, a.list()))
	},
	"schedules.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Schedules.ListPage(ctx, a.list())
	},
	"schedules.get": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Schedules.Get(ctx, a.str("name"))
	},
	"schedules.update": request(func(ctx context.Context, c *client.Client, a args, req api.UpdateScheduleRequest) (any, error) {
		return c.Schedules.Update(ctx, a.str("name"), req, a.opts()...)
	}),
	"schedules.delete": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return none(c.Schedules.Delete(ctx, a.str("name")))
	},

	"workers.create": request(func(ctx context.Context, c *client.Client, a args, req api.CreateWorkerBindingRequest) (any, error) {
		return c.Workers.Create(ctx, req, a.opts()...)
	}),
	"workers.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return collect(c.Workers.List(ctx, a.list()))
	},
	"workers.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Workers.ListPage(ctx, a.list())
	},
	"workers.get": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Workers.Get(ctx, a.str("name"))
	},
	"workers.update": request(func(ctx context.Context, c *client.Client, a args, req api.CreateWorkerBindingRequest) (any, error) {
		return c.Workers.Update(ctx, a.str("name"), req, a.opts()...)
	}),
	"workers.delete": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return none(c.Workers.Delete(ctx, a.str("name")))
	},

	"subscriptions.create": request(func(ctx context.Context, c *client.Client, a args, req api.CreateSubscriptionRequest) (any, error) {
		return c.Subscriptions.Create(ctx, req, a.opts()...)
	}),
	"subscriptions.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return collect(c.Subscriptions.List(ctx, a.list()))
	},
	"subscriptions.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Subscriptions.ListPage(ctx, a.list())
	},
	"subscriptions.get": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Subscriptions.Get(ctx, a.str("name"))
	},
	"subscriptions.update": request(func(ctx context.Context, c *client.Client, a args, req api.UpdateSubscriptionRequest) (any, error) {
		return c.Subscriptions.Update(ctx, a.str("name"), req, a.opts()...)
	}),
	"subscriptions.delete": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return none(c.Subscriptions.Delete(ctx, a.str("name")))
	},
	"subscriptions.enable": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Subscriptions.Enable(ctx, a.str("name"), a.opts()...)
	},
	"subscriptions.disable": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.Subscriptions.Disable(ctx, a.str("name"), a.opts()...)
	},

	"egress.get": func(ctx context.Context, c *client.Client, _ args) (any, error) { return c.Egress.Get(ctx) },
	"egress.put": request(func(ctx context.Context, c *client.Client, a args, req api.EgressPolicy) (any, error) {
		return c.Egress.Put(ctx, req, a.opts()...)
	}),

	"audit.list": func(ctx context.Context, c *client.Client, a args) (any, error) {
		opts, err := a.auditOptions()
		if err != nil {
			return nil, err
		}
		return collect(c.Audit.List(ctx, opts))
	},
	"audit.listPage": func(ctx context.Context, c *client.Client, a args) (any, error) {
		opts, err := a.auditOptions()
		if err != nil {
			return nil, err
		}
		return c.Audit.ListPage(ctx, opts)
	},

	"signingKeys.rotate": func(ctx context.Context, c *client.Client, _ args) (any, error) { return c.SigningKeys.Rotate(ctx) },
	"signingKeys.active": func(ctx context.Context, c *client.Client, _ args) (any, error) { return c.SigningKeys.Active(ctx) },
	"signingKeys.revoke": func(ctx context.Context, c *client.Client, a args) (any, error) {
		return c.SigningKeys.Revoke(ctx, a.str("kid"), a.opts()...)
	},
}

// web sends a request through the gateway and returns the answer as
// {status, headers, body}: the headers by their names in lower case, the
// values of one joined by ", ", and the body as text.
func web(ctx context.Context, c *client.Client, a args) (any, error) {
	query := url.Values{}
	for k, v := range a.query() {
		query.Set(k, v)
	}
	header := http.Header{}
	if h, ok := a.values["headers"].(map[string]any); ok {
		for k, v := range h {
			header.Set(k, fmt.Sprint(v))
		}
	}
	var body []byte
	if s, ok := a.values["body"].(string); ok {
		body = []byte(s)
	}
	resp, err := c.Invocations.HTTP(ctx, client.WebRequest{
		Function: a.str("function"), Ref: a.str("ref"), Method: a.str("method"), Path: a.str("subpath"),
		Query: query, Header: header, Body: body,
	}, a.opts()...)
	if err != nil {
		return nil, err
	}
	headers := map[string]string{}
	for k, values := range resp.Header {
		headers[strings.ToLower(k)] = strings.Join(values, ", ")
	}
	return map[string]any{"status": resp.StatusCode, "headers": headers, "body": string(resp.Body)}, nil
}

// Methods returns the names of the methods the Go runner makes, sorted.
func Methods() []string {
	names := make([]string, 0, len(methods))
	for name := range methods {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}
