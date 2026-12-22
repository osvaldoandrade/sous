package cli

import (
	"github.com/spf13/cobra"
)

// egressOptions are the flags of cs egress set.
type egressOptions struct {
	allowHosts, allowCIDRs, denyHosts []string
	defaultDeny                       bool
	file                              string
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
		RunE: pending,
	}, "putEgressPolicy")
	f := set.Flags()
	f.StringArrayVar(&o.allowHosts, "allow-host", nil, "Host, or *.domain, that functions may reach; repeat for more")
	f.StringArrayVar(&o.allowCIDRs, "allow-cidr", nil, "Address or CIDR range that functions may reach; repeat for more")
	f.StringArrayVar(&o.denyHosts, "deny-host", nil, "Host that functions may not reach, checked first; repeat for more")
	f.BoolVar(&o.defaultDeny, "default-deny", false, "Refuse what nothing allows")
	f.StringVar(&o.file, "file", "", "File with the policy, in JSON; - reads standard input")
	set.MarkFlagsMutuallyExclusive("file", "allow-host")
	set.MarkFlagsMutuallyExclusive("file", "allow-cidr")
	set.MarkFlagsMutuallyExclusive("file", "deny-host")
	set.MarkFlagsMutuallyExclusive("file", "default-deny")
	get := calls(&cobra.Command{
		Use:   "get",
		Short: "Show the egress policy that applies to the functions of the tenant",
		Args:  positional(),
		RunE:  pending,
	}, "getEgressPolicy")
	return newGroup("egress", "Read and replace where the functions of the tenant may connect", get, set)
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
		RunE:    pending,
	}, "getAuditHistory")
	f := list.Flags()
	f.Var(timeValue{ms: &o.since, now: c.app.Now}, "since", "Only the changes from then: a time, or a duration before now such as 24h")
	f.StringVar(&o.actor, "actor", "", "Only the changes of this principal (sub)")
	f.StringVar(&o.action, "action", "", "Only the changes of this action, such as function.publish")
	f.IntVar(&o.limit, "limit", 0, "Print no more than this many changes (default: all)")
	return newGroup("audit", "Read the audit history of the tenant", list)
}

func (c *cli) signingKeyCommand() *cobra.Command {
	var out string
	rotate := calls(&cobra.Command{
		Use:   "rotate",
		Short: "Make a new signing key for the tenant",
		Long: "Make a new Ed25519 key pair for the tenant, which signs the versions published from\n" +
			"then on. The private key is in this answer only: --out writes the key to a file\n" +
			"readable by the user alone, for cs publish --sign-key, and prints its public half.",
		Example: "  cs signing-key rotate --out ~/.sous/acme.key",
		Args:    positional(),
		RunE:    pending,
	}, "rotateSigningKey")
	rotate.Flags().StringVar(&out, "out", "", "Write the key pair to this file, mode 0600, instead of printing the private key")
	active := calls(&cobra.Command{
		Use:   "active",
		Short: "Show the public half of the active signing key",
		Args:  positional(),
		RunE:  pending,
	}, "getActiveSigningKey")
	revoke := calls(&cobra.Command{
		Use:   "revoke <kid>",
		Short: "Revoke a signing key: the versions it signed stop running",
		Args:  positional("<kid>"),
		RunE:  pending,
	}, "revokeSigningKey")
	return newGroup("signing-key", "Manage the keys the tenant signs its versions with", rotate, active, revoke)
}

func (c *cli) namespaceCommand() *cobra.Command {
	list := calls(&cobra.Command{
		Use:   "list",
		Short: "List the namespaces of the tenant",
		Args:  positional(),
		RunE:  pending,
	}, "listNamespaces")
	return newGroup("namespace", "List the namespaces of the tenant", list)
}

func (c *cli) infoCommand() *cobra.Command {
	return calls(&cobra.Command{
		Use:   "info",
		Short: "Show the server: its version, its limits and what it can do",
		Args:  positional(),
		RunE:  pending,
	}, "getInfo")
}
