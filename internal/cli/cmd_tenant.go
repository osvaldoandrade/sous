package cli

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/output"
)

// egressOptions are the flags of cs egress set.
type egressOptions struct {
	allowHosts, allowCIDRs, denyHosts []string
	defaultDeny                       bool
	file                              string
}

// policy is the policy the flags describe.
func (c *cli) policy(o egressOptions) (api.EgressPolicy, error) {
	if o.file == "" {
		return api.EgressPolicy{AllowedHosts: o.allowHosts, AllowedCIDRs: o.allowCIDRs, DeniedHosts: o.denyHosts, DefaultDeny: o.defaultDeny}, nil
	}
	var raw []byte
	var err error
	if o.file == "-" {
		raw, err = io.ReadAll(c.app.Stdin)
	} else {
		raw, err = readFile(o.file)
	}
	if err != nil {
		return api.EgressPolicy{}, failure.Wrap(err, "could not read the policy from "+o.file, "")
	}
	var applied api.AppliedEgressPolicy
	if err := json.Unmarshal(raw, &applied); err != nil {
		return api.EgressPolicy{}, failure.Wrap(err, "the policy in "+o.file+" is not JSON", "write it as cs egress get -o json prints it")
	}
	return applied.EgressPolicy, nil
}

func (c *cli) egressCommand() *cobra.Command {
	var o egressOptions
	set := calls(&cobra.Command{
		Use:   "set",
		Short: "Replace the egress policy of the tenant",
		Long: "Replace the egress policy of the tenant: the hosts and addresses its functions may\n" +
			"reach with cs.http, besides what their manifests allow. The block of private\n" +
			"addresses applies whatever the policy says. --file takes a policy in JSON, such\n" +
			"as cs egress get -o json prints.",
		Example: "  cs egress set --allow-host api.example.com --allow-host '*.stripe.com' --default-deny\n" +
			"  cs egress set --file policy.json",
		Args: positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			policy, err := c.policy(o)
			if err != nil {
				return err
			}
			return c.egressDo(cmd.Context(), func(ctx context.Context, s *session) (api.AppliedEgressPolicy, error) {
				return s.Egress.Put(ctx, policy, client.IdempotencyKey(client.NewIdempotencyKey()))
			})
		},
	}, "putEgressPolicy")
	f := set.Flags()
	f.StringArrayVar(&o.allowHosts, "allow-host", nil, "Host, or *.domain, that functions may reach; repeat for more")
	f.StringArrayVar(&o.allowCIDRs, "allow-cidr", nil, "Address or CIDR range that functions may reach; repeat for more")
	f.StringArrayVar(&o.denyHosts, "deny-host", nil, "Host that functions may not reach, checked first; repeat for more")
	f.BoolVar(&o.defaultDeny, "default-deny", false, "Refuse what nothing allows")
	f.StringVar(&o.file, "file", "", "File with the policy, in JSON; - reads standard input")
	for _, name := range []string{"allow-host", "allow-cidr", "deny-host", "default-deny"} {
		set.MarkFlagsMutuallyExclusive("file", name)
	}
	get := calls(&cobra.Command{
		Use:   "get",
		Short: "Show the egress policy that applies to the functions of the tenant",
		Args:  positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.egressDo(cmd.Context(), func(ctx context.Context, s *session) (api.AppliedEgressPolicy, error) {
				return s.Egress.Get(ctx)
			})
		},
	}, "getEgressPolicy")
	return newGroup("egress", "Read and replace where the functions of the tenant may connect", get, set)
}

func (c *cli) egressDo(ctx context.Context, do func(context.Context, *session) (api.AppliedEgressPolicy, error)) error {
	return c.withSession(ctx, func(ctx context.Context, s *session) error {
		policy, err := do(ctx, s)
		if err != nil {
			return err
		}
		return output.One(c.printer, policy, egressView())
	})
}

// auditOptions are the flags of cs audit list.
type auditOptions struct {
	since         int64
	actor, action string
	limit         int
}

func (c *cli) auditCommand() *cobra.Command {
	var o auditOptions
	list := calls(&cobra.Command{
		Use:     "list",
		Short:   "List the changes made to the tenant, newest first",
		Example: "  cs audit list --since 24h --action function.publish",
		Args:    positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.withSession(cmd.Context(), func(ctx context.Context, s *session) error {
				events, err := collectAtMost(s.Audit.List(ctx, client.AuditListOptions{Since: millis(o.since), Actor: o.actor, Action: o.action}), o.limit)
				if err != nil {
					return err
				}
				return output.Many(c.printer, events, auditView())
			})
		},
	}, "getAuditHistory")
	f := list.Flags()
	f.Var(timeValue{ms: &o.since, now: c.app.Now}, "since", "Only the changes from then: a time, or a duration before now such as 24h")
	f.StringVar(&o.actor, "actor", "", "Only the changes of this principal (sub)")
	f.StringVar(&o.action, "action", "", "Only the changes of this action, such as function.publish")
	f.IntVar(&o.limit, "limit", 0, "Print no more than this many changes (default: all)")
	return newGroup("audit", "Read the audit history of the tenant", list)
}

// rotated is what cs signing-key rotate --out prints: the key without its
// private half, and where that went.
type rotated struct {
	api.SigningKey
	File string `json:"file"`
}

func (c *cli) signingKeyCommand() *cobra.Command {
	var out string
	rotate := calls(&cobra.Command{
		Use:   "rotate",
		Short: "Make a new signing key for the tenant",
		Long: "Make a new Ed25519 key pair for the tenant, which signs the versions published from\n" +
			"then on. The private key is in this answer only: --out writes the key to a file\n" +
			"readable by the user alone, for cs publish --sign-key, and prints its public half.",
		Example: "  cs signing-key rotate --out acme.key",
		Args:    positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			s, err := c.session(cmd.Context())
			if err != nil {
				return err
			}
			if out == "" {
				key, err := s.SigningKeys.Rotate(cmd.Context())
				if err != nil {
					return err
				}
				return output.One(c.printer, key, rotatedKeyView())
			}
			// The file is made before the rotation: the private key is in its
			// answer only, and must have a place to go.
			f, err := createKeyFile(out)
			if err != nil {
				return err
			}
			key, err := s.SigningKeys.Rotate(cmd.Context())
			if err != nil {
				_ = f.Close()
				_ = os.Remove(out)
				return err
			}
			if err := writeKey(f, key); err != nil {
				// The key is not lost: it goes to standard output instead.
				_ = output.One(output.NewPrinter(c.app.Stdout, output.JSON), key, rotatedKeyView())
				return failure.Wrap(err, "could not write the signing key to "+out, "the key pair is printed above; keep it")
			}
			public := api.SigningKey{KID: key.KID, Algorithm: key.Algorithm, PublicKey: key.PublicKey, CreatedAtMS: key.CreatedAtMS}
			return output.One(c.printer, rotated{SigningKey: public, File: out}, output.View[rotated]{
				Columns: append(columnsOf(signingKeyView().Columns, func(r rotated) api.SigningKey { return r.SigningKey }),
					column[rotated]{Name: "file", Value: func(r rotated) string { return r.File }}),
			})
		},
	}, "rotateSigningKey")
	rotate.Flags().StringVar(&out, "out", "", "Write the key pair to this file, mode 0600, instead of printing the private key")
	active := calls(&cobra.Command{
		Use:   "active",
		Short: "Show the public half of the active signing key",
		Args:  positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.signingKeyDo(cmd.Context(), func(ctx context.Context, s *session) (api.SigningKey, error) {
				return s.SigningKeys.Active(ctx)
			})
		},
	}, "getActiveSigningKey")
	revoke := calls(&cobra.Command{
		Use:   "revoke <kid>",
		Short: "Revoke a signing key: the versions it signed stop running",
		Args:  positional("<kid>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.signingKeyDo(cmd.Context(), func(ctx context.Context, s *session) (api.SigningKey, error) {
				return s.SigningKeys.Revoke(ctx, args[0], client.IdempotencyKey(client.NewIdempotencyKey()))
			})
		},
	}, "revokeSigningKey")
	return newGroup("signing-key", "Manage the keys the tenant signs its versions with", rotate, active, revoke)
}

func (c *cli) signingKeyDo(ctx context.Context, do func(context.Context, *session) (api.SigningKey, error)) error {
	return c.withSession(ctx, func(ctx context.Context, s *session) error {
		key, err := do(ctx, s)
		if err != nil {
			return err
		}
		return output.One(c.printer, key, signingKeyView())
	})
}

// columnsOf are the columns of a view of U, read from a T.
func columnsOf[T, U any](cols []column[U], get func(T) U) []column[T] {
	out := make([]column[T], len(cols))
	for i, col := range cols {
		value := col.Value
		out[i] = column[T]{Name: col.Name, Value: func(t T) string { return value(get(t)) }}
	}
	return out
}

// rotatedKeyView shows the private key too: the answer of a rotation is the
// only place it is.
func rotatedKeyView() output.View[api.RotatedSigningKey] {
	return output.View[api.RotatedSigningKey]{
		Columns: append(columnsOf(signingKeyView().Columns, func(k api.RotatedSigningKey) api.SigningKey {
			return api.SigningKey{KID: k.KID, Algorithm: k.Algorithm, PublicKey: k.PublicKey, CreatedAtMS: k.CreatedAtMS}
		}), column[api.RotatedSigningKey]{Name: "private key", Value: func(k api.RotatedSigningKey) string {
			return base64.StdEncoding.EncodeToString(k.PrivateKey)
		}}),
	}
}

// createKeyFile creates the file of a key pair at path, readable by the
// user alone. A file that exists is not replaced: it may hold the only copy
// of a key.
func createKeyFile(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, failure.Wrap(err, "could not make the directory of "+path, "")
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // G304: the user names the file to write the key to
	if err != nil {
		return nil, failure.Wrap(err, "could not create "+path, "name a file that does not exist")
	}
	return f, nil
}

// writeKey writes key to f, which it closes.
func writeKey(f *os.File, key api.RotatedSigningKey) error {
	// The private key is written on purpose, to the file of the user alone.
	raw, err := json.MarshalIndent(key, "", "  ") //nolint:gosec // G117: see above
	if err == nil {
		_, err = f.Write(append(raw, '\n'))
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (c *cli) namespaceCommand() *cobra.Command {
	list := calls(&cobra.Command{
		Use:   "list",
		Short: "List the namespaces of the tenant",
		Args:  positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return c.withSession(cmd.Context(), func(ctx context.Context, s *session) error {
				namespaces, err := collect(s.Namespaces.List(ctx, client.ListOptions{}))
				if err != nil {
					return err
				}
				return output.Many(c.printer, namespaces, namespaceView())
			})
		},
	}, "listNamespaces")
	return newGroup("namespace", "List the namespaces of the tenant", list)
}

func (c *cli) infoCommand() *cobra.Command {
	return calls(&cobra.Command{
		Use:   "info",
		Short: "Show the server: its version, its limits and what it can do",
		Long:  "Show the server of the profile: its version, its limits and what it can do. It needs\nno login: only the URL of the profile, or " + EnvAPIURL + ".",
		Args:  positional(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			t, err := c.target()
			if err != nil {
				return err
			}
			if t.Profile.APIURL == "" {
				return failure.Usage("no control plane to ask", "log in with cs auth login, or set "+EnvAPIURL)
			}
			cl, err := c.newClient(t.Profile, "", nil)
			if err != nil {
				return err
			}
			info, err := cl.Info.Get(cmd.Context())
			if err != nil {
				return err
			}
			return output.One(c.printer, info, infoView())
		},
	}, "getInfo")
}
